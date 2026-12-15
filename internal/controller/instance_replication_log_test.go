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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// replicationLogDNSError is an entry of the 4.0.3 image's replication.log
// for a replica whose name doesn't resolve (logged twice for one commit).
const replicationLogDNSError = `
44a3099b2876 (primary) Sat Dec  5 17:10:30 2026
	Database: /var/lib/firebird/data/test.fdb
	ERROR: Unable to complete network request to host "%s".
	Failed to locate host machine.
	The specified name was not found in the hosts file or Domain Name Services.
`

// replicationLogRefusedError is an entry of the 5.0.4 image's
// replication.log for a replica nothing listens on.
const replicationLogRefusedError = `
3f9cd55f86b3 (primary) Sat Dec  5 17:12:53 2026
	Database: /var/lib/firebird/data/%s
	ERROR: Unable to complete network request to host "%s".
	Failed to establish a connection.
`

// replicationLogWarning is a warning entry, as a replica logs a conflict.
const replicationLogWarning = `
35385e5b2176 (replica) Sat Dec  5 17:13:02 2026
	Database: /var/lib/firebird/data/test.fdb
	WARNING: Record being updated in table T does not exist, inserting instead
`

// testReplicaLogHost is the host the primary logs for testReplica0.
func testReplicaLogHost(instance *kubebirdv1.Instance, name string) string {
	return strings.TrimSuffix(replicaHost(instance, name), "/3050")
}

func TestParseReplicationLog(t *testing.T) {
	text := fmt.Sprintf(replicationLogDNSError, "test-replica-0.test-replica.default.svc") +
		replicationLogWarning +
		"\nhost (primary) Sat Dec  5 17:12:53 2026\n\tDatabase: /var/lib/firebird/data/b.fdb\n\tERROR: Something else went wrong\n" +
		"\nhost (primary) Sat Dec  5 17:12:53 2026\n\tDatabase: /elsewhere/c.fdb\n\tERROR: Unable to complete network request to host \"x\".\n"
	got := parseReplicationLog(text)
	want := []replicationLogError{
		{database: "test.fdb", host: "test-replica-0.test-replica.default.svc",
			message: `Unable to complete network request to host "test-replica-0.test-replica.default.svc". ` +
				"Failed to locate host machine. The specified name was not found in the hosts file or Domain Name Services."},
		{database: streamingTestDatabaseB, message: "Something else went wrong"},
		{host: "x", message: `Unable to complete network request to host "x".`},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("parseReplicationLog() =\n%+v\nwant\n%+v", got, want)
	}
	if got := parseReplicationLog(""); got != nil {
		t.Fatalf("parseReplicationLog(\"\") = %+v, want none", got)
	}
}

// runReplicationLogRead runs replicationLogReadScript against file.
func runReplicationLogRead(t *testing.T, file string, offset, limit int) (int64, int64, string) {
	t.Helper()
	out, err := exec.Command("sh", "-c", replicationLogReadScript, "sh", file,
		strconv.Itoa(offset), strconv.Itoa(limit)).Output()
	if err != nil {
		t.Fatal(err)
	}
	off, size, text, err := parseReplicationLogRead(string(out))
	if err != nil {
		t.Fatal(err)
	}
	return off, size, text
}

func TestReplicationLogReadScript(t *testing.T) {
	file := filepath.Join(t.TempDir(), "replication.log")
	if off, size, text := runReplicationLogRead(t, file, 7, 100); off != 0 || size != 0 || text != "" {
		t.Fatalf("missing log: %d %d %q, want 0 0 \"\"", off, size, text)
	}
	writeFile(t, file, "first\nsecond\n")
	if off, size, text := runReplicationLogRead(t, file, 6, 100); off != 6 || size != 13 || text != "second\n" {
		t.Fatalf("from 6: %d %d %q, want 6 13 \"second\\n\"", off, size, text)
	}
	if off, _, text := runReplicationLogRead(t, file, 0, 4); off != 0 || text != "firs" {
		t.Fatalf("limited: %d %q, want 0 \"firs\"", off, text)
	}
	// A fresh PVC: the log is shorter than the offset.
	if off, _, text := runReplicationLogRead(t, file, 500, 100); off != 0 || text != "first\nsecond\n" {
		t.Fatalf("shorter log: %d %q, want it from the start", off, text)
	}
	if off, _, text := runReplicationLogRead(t, file, 13, 100); off != 13 || text != "" {
		t.Fatalf("at the end: %d %q, want nothing", off, text)
	}
}

// replicationLogTestInstance returns an Instance with a Streaming replica
// holding both databases, a Seeding one holding the security database and
// getting test.fdb, and a Pending one.
func replicationLogTestInstance() *kubebirdv1.Instance {
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming,
			Databases: []string{testSecurityDatabase4, seedTestDatabase}},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: kubebirdv1.ReplicaStateSeeding,
			Databases: []string{testSecurityDatabase4}},
		kubebirdv1.ReplicaStatus{Name: testReplica2, State: kubebirdv1.ReplicaStatePending})
	instance.Status.Replicas = 1
	instance.Status.Replication.SeedID = "seed1"
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{
		{Name: testReplica1, Databases: []string{seedTestDatabase}}}}
	return instance
}

func TestApplyReplicationLogErrors(t *testing.T) {
	instance := replicationLogTestInstance()
	status := instance.Status.Replication

	// Another host (a replica scaled away) and a Pending replica: nothing.
	if applyReplicationLogErrors(instance, []replicationLogError{
		{database: seedTestDatabase, host: "test-replica-7.test-replica.default.svc"},
		{database: seedTestDatabase, host: testReplicaLogHost(instance, testReplica2)},
	}) {
		t.Fatal("an unknown host or a Pending replica changed status")
	}

	// The Streaming replica named fails, and leaves replication.conf.
	if !applyReplicationLogErrors(instance, []replicationLogError{{database: seedTestDatabase,
		host: testReplicaLogHost(instance, testReplica0) + "/3050", message: "Unable to complete network request"}}) {
		t.Fatal("a Streaming replica's error changed nothing")
	}
	if r0 := status.Replicas[0]; r0.State != kubebirdv1.ReplicaStateFailed ||
		!strings.Contains(r0.Message, "Missed the primary's changes to "+seedTestDatabase+": Unable to complete network request") {
		t.Fatalf("replica 0 = %+v, want Failed with the error", r0)
	}
	if instance.Status.Replicas != 0 {
		t.Fatalf("status.replicas = %d, want 0", instance.Status.Replicas)
	}
	// It stays in replication.conf until its seed, so that restarts the
	// primary only once.
	if r0 := status.Replicas[0]; r0.FailedAt == nil {
		t.Fatal("failedAt not set")
	}
	if !slices.Contains(replicaTargets(instance)[seedTestDatabase], testReplica0) {
		t.Fatal("the Failed replica left replication.conf")
	}

	// The Seeding replica, named through its database only: its seed now
	// copies every database, and replication.conf doesn't change.
	before := replicaTargets(instance)
	if !applyReplicationLogErrors(instance, []replicationLogError{{database: testSecurityDatabase4, message: "lost"}}) {
		t.Fatal("a Seeding replica's error changed nothing")
	}
	if r1 := status.Replicas[1]; r1.State != kubebirdv1.ReplicaStateSeeding || len(r1.Databases) != 0 {
		t.Fatalf("replica 1 = %+v, want Seeding with no database kept", r1)
	}
	if got := status.Seed.Replicas[0].Databases; !slices.Equal(got, []string{testSecurityDatabase4, seedTestDatabase}) {
		t.Fatalf("seed databases = %v, want every database", got)
	}
	if after := replicaTargets(instance); !slices.Equal(after[seedTestDatabase], before[seedTestDatabase]) ||
		!slices.Equal(after[testSecurityDatabase4], before[testSecurityDatabase4]) {
		t.Fatalf("replication.conf targets changed: %v, then %v", before, after)
	}

	// Once the seed is released (the primary serves again), the Seeding
	// replica's copy is installed: it fails, like a streaming one.
	status.Seed.Released = true
	before = replicaTargets(instance)
	if !applyReplicationLogErrors(instance, []replicationLogError{{database: testSecurityDatabase4, message: "lost"}}) {
		t.Fatal("a released Seeding replica's error changed nothing")
	}
	if r1 := status.Replicas[1]; r1.State != kubebirdv1.ReplicaStateFailed || !strings.Contains(r1.Message, "lost") {
		t.Fatalf("replica 1 = %+v, want Failed with the error", r1)
	}
	// Still listed for every database its seed installed.
	if after := replicaTargets(instance); !slices.Equal(after[seedTestDatabase], before[seedTestDatabase]) ||
		!slices.Equal(after[testSecurityDatabase4], before[testSecurityDatabase4]) {
		t.Fatalf("replication.conf targets changed: %v, then %v", before, after)
	}
}

// replicationLogTestEnv returns a seed test env with the instance and its
// primary pod, the log on the primary's PVC holding text.
func replicationLogTestEnv(t *testing.T, instance *kubebirdv1.Instance, primary *corev1.Pod, text string) *seedTestEnv {
	t.Helper()
	env := newSeedTestEnv(t, instance, nil, primary)
	writeFile(t, filepath.Join(env.primary, replicationLogFileName), text)
	return env
}

func TestReconcileReplicationLog(t *testing.T) {
	ctx := context.Background()
	instance := replicationLogTestInstance()
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Replicas = instance.Status.Replication.Replicas[:1]
	entry := fmt.Sprintf(replicationLogDNSError, testReplicaLogHost(instance, testReplica0))
	partial := "\nhost (primary) Sat"
	env := replicationLogTestEnv(t, instance, seedTestPod(seedTestPrimaryPod, seedPodServing, true, ""), entry+partial)
	r := env.r

	if err := r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	status := instance.Status.Replication
	if status.Replicas[0].State != kubebirdv1.ReplicaStateFailed {
		t.Fatalf("replica = %+v, want Failed", status.Replicas[0])
	}
	// The partial line is read again next time.
	if want := int64(len(entry) + 1); status.LogOffset != want {
		t.Fatalf("logOffset = %d, want %d", status.LogOffset, want)
	}
	if got := env.commands("sh -c " + replicationLogReadScript); len(got) != 1 ||
		!strings.Contains(got[0], filepath.Join(env.primary, replicationLogFileName)+" 0 ") {
		t.Fatalf("reads = %q, want one of the log from 0", got)
	}

	// Already read: no status write, even with the replica Streaming again.
	status.Replicas[0].State = kubebirdv1.ReplicaStateStreaming
	if err := r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if status.Replicas[0].State != kubebirdv1.ReplicaStateStreaming {
		t.Fatal("an entry already read failed the replica again")
	}

	// A primary neither ready nor held isn't read.
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, false, ""))
	if err := r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := env.commands("sh -c " + replicationLogReadScript); len(got) != 2 {
		t.Fatalf("reads = %d, want 2 (none while starting)", len(got))
	}
}

// TestReconcileReplicationLogHeld reads the log of a primary held for a
// seed, from its replica-seed container, and widens the seed of a target
// it names.
func TestReconcileReplicationLogHeld(t *testing.T) {
	ctx := context.Background()
	instance := replicationLogTestInstance()
	text := fmt.Sprintf(replicationLogRefusedError, seedTestDatabase, testReplicaLogHost(instance, testReplica1))
	env := replicationLogTestEnv(t, instance, seedTestPod(seedTestPrimaryPod, seedPodHeld, false, "seed1"), text)
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Seed.Replicas[0].Databases; !slices.Equal(got, []string{testSecurityDatabase4, seedTestDatabase}) {
		t.Fatalf("seed databases = %v, want every database", got)
	}
	if instance.Status.Replication.LogOffset != int64(len(text)) {
		t.Fatalf("logOffset = %d, want %d", instance.Status.Replication.LogOffset, len(text))
	}
}

// TestReconcileReplicationLogMore keeps reading a log longer than one read
// before anything else.
func TestReconcileReplicationLogMore(t *testing.T) {
	ctx := context.Background()
	instance := replicationLogTestInstance()
	line := strings.Repeat("x", 1023) + "\n"
	env := replicationLogTestEnv(t, instance, seedTestPod(seedTestPrimaryPod, seedPodServing, true, ""),
		strings.Repeat(line, replicationLogReadLimit/len(line)+10))
	wantWaiting(t, env.r.reconcileReplicationLog(ctx, instance), "a long log")
	if got := instance.Status.Replication.LogOffset; got != replicationLogReadLimit {
		t.Fatalf("logOffset = %d, want %d", got, replicationLogReadLimit)
	}
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
}

func TestFenceFailedReplicas(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateFailed},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: kubebirdv1.ReplicaStateStreaming})
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(testReplica0, seedPodServing, true, ""), seedTestPod(testReplica1, seedPodServing, true, ""))
	for _, name := range []string{testReplica0, testReplica1} {
		writeFile(t, filepath.Join(env.roots[name], replicaSeededMarkerName), "seed1")
	}
	if err := env.r.fenceFailedReplicas(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(env.roots[testReplica0], replicaSeededMarkerName)); !os.IsNotExist(err) {
		t.Fatalf("the Failed replica's marker is still there: %v", err)
	}
	if _, err := os.Stat(filepath.Join(env.roots[testReplica1], replicaSeededMarkerName)); err != nil {
		t.Fatalf("the Streaming replica's marker is gone: %v", err)
	}

	// Not ready any more: no exec.
	env.setPod(t, seedTestPod(testReplica0, seedPodServing, false, ""))
	n := len(env.commands("sh -c rm"))
	if err := env.r.fenceFailedReplicas(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := len(env.commands("sh -c rm")); got != n {
		t.Fatalf("fenced a replica that isn't ready: %d removals, want %d", got, n)
	}
}

func TestPrimaryReplicationLogMount(t *testing.T) {
	instance := replicationTestInstance(1)
	r := replicationTestReconciler(t, instance, instance)
	sts := replicationTestStatefulSet(t, r, instance)
	var mounted bool
	for _, c := range sts.Spec.Template.Spec.Containers {
		for _, m := range c.VolumeMounts {
			if m.MountPath == replicationLogMountPath {
				mounted = c.Name == containerName && m.Name == primaryVolumeName && m.SubPath == replicationLogFileName && !m.ReadOnly
			}
		}
	}
	if !mounted {
		t.Fatal("replication.log isn't mounted from the primary's PVC into the firebird container")
	}
	if init := sts.Spec.Template.Spec.InitContainers[0].Command[2]; !strings.HasSuffix(init, replicationLogInitScript()) {
		t.Fatalf("security-database-init doesn't end creating the log:\n%s", init)
	}

	instance = replicationTestInstance(0)
	r = replicationTestReconciler(t, instance, instance)
	sts = replicationTestStatefulSet(t, r, instance)
	if strings.Contains(sts.Spec.Template.Spec.InitContainers[0].Command[2], replicationLogFileName) {
		t.Fatal("an Instance without replicas creates the log")
	}
	for _, m := range sts.Spec.Template.Spec.Containers[0].VolumeMounts {
		if m.MountPath == replicationLogMountPath {
			t.Fatal("an Instance without replicas mounts the log")
		}
	}
}

func TestReplicationLogPoll(t *testing.T) {
	r := &InstanceReconciler{}
	if got := r.replicationLogPoll(replicationTestInstance(1)); got != DefaultReplicationLogPollInterval {
		t.Fatalf("with replicas: %v, want %v", got, DefaultReplicationLogPollInterval)
	}
	if got := r.replicationLogPoll(replicationTestInstance(0)); got != 0 {
		t.Fatalf("without replicas: %v, want 0", got)
	}
	r.ReplicationLogPollInterval = 5 * time.Minute
	if got := r.replicationLogPoll(replicationTestInstance(1)); got != 5*time.Minute {
		t.Fatalf("configured: %v, want 5m", got)
	}
	if got := r.replicationLogPoll(replicationTestInstance(0)); got != 0 {
		t.Fatalf("configured, without replicas: %v, want 0", got)
	}
}

func TestForgetReplicaSeedResetsLogOffset(t *testing.T) {
	instance := replicationLogTestInstance()
	instance.Status.Replication.LogOffset = 42
	forgetReplicaSeed(instance)
	if instance.Status.Replication.LogOffset != 0 {
		t.Fatal("forgetReplicaSeed kept the log offset of the old PVC")
	}
}

// TestMissedChangesRestartPrimaryOnce checks that a streaming replica that
// missed changes, then the seed started for it once its pod is back, leave
// the primary's replication.conf as it was: only the seed's hold restarts
// the primary.
func TestMissedChangesRestartPrimaryOnce(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming,
			Databases: []string{testSecurityDatabase4, seedTestDatabase}})
	env := newSeedTestEnv(t, instance, []string{testReplica0},
		seedTestPod(testReplica0, seedPodServing, false, ""))
	want := replicationConfig(instance, replicationTestPassword)

	if !applyReplicationLogErrors(instance, []replicationLogError{{database: seedTestDatabase,
		host: testReplicaLogHost(instance, testReplica0), message: "Unable to complete network request"}}) {
		t.Fatal("the error changed nothing")
	}
	if got := replicationConfig(instance, replicationTestPassword); got != want {
		t.Fatalf("replication.conf changed once the replica failed:\n%s\nwant\n%s", got, want)
	}

	wantWaiting(t, env.r.startReplicaSeed(ctx, instance, rolledOutStatefulSet(true)), "starting the seed")
	replica := instance.Status.Replication.Replicas[0]
	if replica.State != kubebirdv1.ReplicaStateSeeding || replica.FailedAt != nil || instance.Status.Replication.SeedID == "" {
		t.Fatalf("replica = %+v, seedID %q; want Seeding, failedAt cleared, a seed", replica, instance.Status.Replication.SeedID)
	}
	if got := replicationConfig(instance, replicationTestPassword); got != want {
		t.Fatalf("replication.conf changed when the seed started:\n%s\nwant\n%s", got, want)
	}
}

func TestDetachUnreachableReplicas(t *testing.T) {
	ctx := context.Background()
	const replica2, replica3 = "test-replica-2", "test-replica-3"
	long := metav1.NewTime(time.Now().Add(-2 * replicaRejoinTimeout))
	recent := metav1.Now()
	failed := func(name string, at metav1.Time) kubebirdv1.ReplicaStatus {
		return kubebirdv1.ReplicaStatus{Name: name, State: kubebirdv1.ReplicaStateFailed,
			Databases: []string{testSecurityDatabase4, seedTestDatabase}, FailedAt: &at}
	}
	instance := seedTestInstance([]string{seedTestDatabase},
		failed(testReplica0, long), // no pod: detached
		failed(testReplica1, long), // held for a seed: kept
		failed(replica2, recent),   // no pod, but recent: kept
		failed(replica3, long))     // crashlooping: detached
	crashing := seedTestPod(replica3, seedPodServing, false, "")
	crashing.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: containerName, RestartCount: 3,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}}}}
	env := newSeedTestEnv(t, instance, nil, seedTestPod(testReplica1, seedPodHeld, false, ""), crashing)

	if err := env.r.detachUnreachableReplicas(ctx, instance); err != nil {
		t.Fatal(err)
	}
	targets := replicaTargets(instance)[seedTestDatabase]
	for name, listed := range map[string]bool{testReplica0: false, testReplica1: true, replica2: true, replica3: false} {
		if slices.Contains(targets, name) != listed {
			t.Errorf("%s in replication.conf = %v, want %v", name, !listed, listed)
		}
	}
}
