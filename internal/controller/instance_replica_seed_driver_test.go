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
	"errors"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/remotecommand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	seedTestPrimaryPod = "test-0-0"
	seedTestDatabaseB  = "b.fdb"
)

// podFS is a fake pod exec that runs the command on this machine, with the
// pod's data path moved into root, logging every command to log.
type podFS struct {
	root string
	mu   *sync.Mutex
	log  *[]string
}

func (p podFS) handler() fakeExecHandler {
	return func(ctx context.Context, query url.Values, opts remotecommand.StreamOptions) error {
		command := slices.Clone(query["command"])
		for i := range command {
			command[i] = strings.ReplaceAll(command[i], primaryDataMountPath, p.root)
		}
		p.mu.Lock()
		*p.log = append(*p.log, strings.Join(command, " "))
		p.mu.Unlock()
		cmd := exec.CommandContext(ctx, command[0], command[1:]...)
		if opts.Stdin != nil {
			cmd.Stdin = opts.Stdin
		}
		cmd.Stdout, cmd.Stderr = opts.Stdout, opts.Stderr
		return cmd.Run()
	}
}

// seedTestEnv is a reconciler on a fake client whose execs into the primary
// and the replicas run against temporary directories.
type seedTestEnv struct {
	r       *InstanceReconciler
	primary string
	roots   map[string]string
	mu      sync.Mutex
	log     []string
}

func newSeedTestEnv(t *testing.T, instance *kubebirdv1.Instance, replicas []string, objs ...client.Object) *seedTestEnv {
	t.Helper()
	env := &seedTestEnv{roots: map[string]string{}}
	handlers := map[string]fakeExecHandler{}
	for _, pod := range append([]string{seedTestPrimaryPod}, replicas...) {
		root := filepath.Join(t.TempDir(), "data")
		if err := os.MkdirAll(root, 0o755); err != nil {
			t.Fatal(err)
		}
		env.roots[pod] = root
		fs := podFS{root: root, mu: &env.mu, log: &env.log}
		for _, container := range []string{containerName, replicaSeedContainerName} {
			handlers[pod+"/"+container] = fs.handler()
		}
	}
	env.primary = env.roots[seedTestPrimaryPod]
	r, _ := fakeExecReconciler(t, handlers)
	base := replicationTestReconciler(t, instance, append(objs, instance)...)
	r.Client, r.Scheme = base.Client, base.Scheme
	env.r = r
	t.Cleanup(func() {
		for key := range env.r.seeds.runs {
			env.r.stopSeedRun(key, "")
		}
	})
	return env
}

// commands returns the commands run so far starting with prefix.
func (e *seedTestEnv) commands(prefix string) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for _, c := range e.log {
		if strings.HasPrefix(c, prefix) {
			out = append(out, c)
		}
	}
	return out
}

// seedTestInstance returns an Instance with created and published
// databases and replicas in the given states.
func seedTestInstance(databases []string, replicas ...kubebirdv1.ReplicaStatus) *kubebirdv1.Instance {
	instance := replicationTestInstance(int32(len(replicas)), databases...)
	for _, db := range databases {
		instance.Spec.Databases = append(instance.Spec.Databases, kubebirdv1.DatabaseSpec{Name: db})
	}
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{
		PublishedDatabases: append([]string{testSecurityDatabase4}, databases...),
		Replicas:           replicas,
	}
	return instance
}

// seedTestPod returns a pod in the given state, annotated with seedID.
func seedTestPod(name string, state seedPodState, ready bool, seedID string) *corev1.Pod {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace, UID: "uid-1"}}
	if seedID != "" {
		pod.Annotations = map[string]string{replicaSeedIDAnnotationKey: seedID}
	}
	switch state {
	case seedPodHeld:
		pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{Name: replicaSeedContainerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: containerName,
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PodInitializing"}}}}
	case seedPodServing:
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: containerName,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}
	}
	if ready {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	}
	return pod
}

// setPod creates or replaces pod in the fake client.
func (e *seedTestEnv) setPod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	ctx := context.Background()
	existing := &corev1.Pod{}
	if err := e.r.Get(ctx, client.ObjectKeyFromObject(pod), existing); err == nil {
		if err := e.r.Delete(ctx, existing); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.r.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
}

func (e *seedTestEnv) podExists(t *testing.T, name string) bool {
	t.Helper()
	err := e.r.Get(context.Background(), client.ObjectKey{Namespace: resourceNamespace, Name: name}, &corev1.Pod{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

// wantWaiting checks err is a waitingError.
func wantWaiting(t *testing.T, err error, what string) {
	t.Helper()
	if _, ok := errors.AsType[*waitingError](err); !ok {
		t.Fatalf("%s: got %v, want a waitingError", what, err)
	}
}

// waitSeedRun waits for the Instance's copy to return, and returns its error.
func (e *seedTestEnv) waitSeedRun(t *testing.T, instance *kubebirdv1.Instance) error {
	t.Helper()
	run := e.r.seedRunFor(client.ObjectKeyFromObject(instance))
	if run == nil {
		t.Fatal("no copy started")
	}
	select {
	case <-run.done:
	case <-time.After(30 * time.Second):
		t.Fatal("copy still running")
	}
	run.mu.Lock()
	defer run.mu.Unlock()
	return run.err
}

// TestReplicaSeedFlow drives a seed from start to finish: a Pending replica
// gets every database, then, once streaming, only a database created later.
func TestReplicaSeedFlow(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStatePending})
	env := newSeedTestEnv(t, instance, []string{testReplica0},
		seedTestPod(testReplica0, seedPodHeld, false, ""))
	r := env.r
	primarySTS := rolledOutStatefulSet(true)
	writeFile(t, filepath.Join(env.primary, testSecurityDatabase4), "primary security database")
	writeFile(t, filepath.Join(env.primary, seedTestDatabase), strings.Repeat("a", 3<<20))

	// Start: the held replica becomes a target for every database.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "starting the seed")
	status := instance.Status.Replication
	seedID := status.SeedID
	if seedID == "" || status.Seed == nil || len(status.Seed.Replicas) != 1 ||
		!slices.Equal(status.Seed.Replicas[0].Databases, []string{testSecurityDatabase4, seedTestDatabase}) {
		t.Fatalf("seed = %q, %+v; want test-1-0 with every database", seedID, status.Seed)
	}
	if status.Replicas[0].State != kubebirdv1.ReplicaStateSeeding {
		t.Fatalf("replica state = %s, want Seeding", status.Replicas[0].State)
	}

	// The primary's pod template now holds it for that seed.
	sts := replicationTestStatefulSet(t, r, instance)
	inits := sts.Spec.Template.Spec.InitContainers
	if names := containerNames(inits); !slices.Equal(names, []string{
		fenceContainerName, securityDatabaseInitContainerName, replicaSeedContainerName,
	}) || !strings.Contains(inits[2].Command[2], replicaSeedDoneMarker(seedID)) {
		t.Fatalf("init containers = %v, want fence, security-database-init then replica-seed for seed %s", names, seedID)
	}
	if got := sts.Spec.Template.Annotations[replicaSeedIDAnnotationKey]; got != seedID {
		t.Fatalf("seed ID annotation = %q, want %q", got, seedID)
	}

	// Until the primary restarts into the copy window, nothing is copied.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "waiting for the primary")
	if r.seedRunFor(client.ObjectKeyFromObject(instance)) != nil {
		t.Fatal("copy started before the primary was held")
	}
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodHeld, false, seedID))

	// Copy: into the replica's seed directory, with the seed ID and manifest.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "copying")
	if err := env.waitSeedRun(t, instance); err != nil {
		t.Fatal(err)
	}
	replicaRoot := env.roots[testReplica0]
	seedDir := filepath.Join(replicaRoot, replicaSeedDirName)
	for _, name := range []string{testSecurityDatabase4, seedTestDatabase} {
		if readFile(t, filepath.Join(seedDir, name)) != readFile(t, filepath.Join(env.primary, name)) {
			t.Errorf("copy of %s differs from the primary's", name)
		}
	}
	if got := readFile(t, filepath.Join(seedDir, replicaSeedManifestName)); got != testSecurityDatabase4+"\n"+seedTestDatabase+"\n" {
		t.Errorf("manifest = %q", got)
	}
	if got := readFile(t, filepath.Join(seedDir, replicaSeedIDName)); got != seedID {
		t.Errorf("seed ID file = %q, want %q", got, seedID)
	}

	// Progress reaches the replica's message.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "installing")
	if msg := instance.Status.Replication.Replicas[0].Message; !strings.Contains(msg, "installing") || !strings.Contains(msg, "3.0 MiB") {
		t.Errorf("replica message = %q, want the copy's size and the install", msg)
	}

	// The operator restarts while the replica installs: no copy again.
	restarted := &InstanceReconciler{Client: r.Client, Scheme: r.Scheme, RestConfig: r.RestConfig,
		ClientSet: r.ClientSet, newExecutor: r.newExecutor}
	cats := len(env.commands(binCat + " "))
	wantWaiting(t, restarted.reconcileReplicaSeed(ctx, instance, primarySTS), "resuming while installing")
	if restarted.seedRunFor(client.ObjectKeyFromObject(instance)) != nil || len(env.commands(binCat+" ")) != cats {
		t.Fatal("copied again although the replica holds the manifest")
	}

	// The replica's own script installs the copy and records the seed ID.
	out, err := seedScriptCommand(t, filepath.Dir(replicaRoot), replicaSeedScript(false)).CombinedOutput()
	if err != nil {
		t.Fatalf("replica-seed script: %v\n%s", err, out)
	}
	env.setPod(t, seedTestPod(testReplica0, seedPodServing, true, ""))

	finishSeedFlow(t, env, instance, seedID, primarySTS)
	status = instance.Status.Replication
	if status.SeedID != seedID {
		t.Errorf("seedID = %q after the seed, want it kept", status.SeedID)
	}

}

// finishSeedFlow ends TestReplicaSeedFlow's seed: the copy window ends,
// the replica stays Seeding until the primary is ready, then streams.
func finishSeedFlow(t *testing.T, env *seedTestEnv, instance *kubebirdv1.Instance, seedID string, primarySTS *appsv1.StatefulSet) {
	t.Helper()
	ctx := context.Background()
	r := env.r
	// The copy window ends: the primary's server may start, but the
	// replica stays Seeding until the primary serves.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "releasing the primary")
	if !exists(filepath.Join(env.primary, replicaSeedDoneMarkerPrefix+seedID)) {
		t.Fatal("the primary's done marker wasn't written")
	}
	status := instance.Status.Replication
	if status.Seed == nil || !status.Seed.Released || status.Replicas[0].State != kubebirdv1.ReplicaStateSeeding ||
		instance.Status.Replicas != 0 {
		t.Fatalf("after the copy window: seed %+v, replica %+v, status.replicas %d; want it released, still Seeding",
			status.Seed, status.Replicas[0], instance.Status.Replicas)
	}
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, false, seedID))
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "waiting for the primary to be ready")
	if instance.Status.Replication.Replicas[0].State != kubebirdv1.ReplicaStateSeeding {
		t.Fatal("the replica streams before the primary is ready")
	}

	// Finish: once the primary is ready, the replica streams.
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, true, seedID))
	if err := r.reconcileReplicaSeed(ctx, instance, primarySTS); err != nil {
		t.Fatal(err)
	}
	status = instance.Status.Replication
	replica := status.Replicas[0]
	if status.Seed != nil || replica.State != kubebirdv1.ReplicaStateStreaming ||
		!slices.Equal(replica.Databases, []string{testSecurityDatabase4, seedTestDatabase}) || instance.Status.Replicas != 1 {
		t.Fatalf("after the seed: seed %+v, replica %+v, status.replicas %d; want it streaming every database",
			status.Seed, replica, instance.Status.Replicas)
	}
}

// TestReplicaSeedAddsDatabase checks a streaming replica is seeded with a
// database created later, and only that one, restarted only once the
// primary is held.
func TestReplicaSeedAddsDatabase(t *testing.T) {
	ctx := context.Background()
	all := []string{testSecurityDatabase4, seedTestDatabase}
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming, Databases: all})
	seedID := seedTestID
	instance.Status.Replication.SeedID = seedID
	env := newSeedTestEnv(t, instance, []string{testReplica0},
		seedTestPod(seedTestPrimaryPod, seedPodServing, true, seedID),
		seedTestPod(testReplica0, seedPodServing, true, ""))
	r := env.r
	primarySTS := rolledOutStatefulSet(true)
	replicaRoot := env.roots[testReplica0]
	writeFile(t, filepath.Join(replicaRoot, replicaSeededMarkerName), seedID)

	// Nothing to seed yet.
	if err := r.reconcileReplicaSeed(ctx, instance, primarySTS); err != nil || instance.Status.Replication.Seed != nil {
		t.Fatalf("reconcileReplicaSeed = %v, seed %+v; want none", err, instance.Status.Replication.Seed)
	}

	// A database created later: the streaming replica gets only that one.
	// Spec first: Update reads the stored status back into instance.
	instance.Spec.Databases = append(instance.Spec.Databases, kubebirdv1.DatabaseSpec{Name: seedTestDatabaseB})
	if err := r.Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	instance.Status.Databases = append(instance.Status.Databases, seedTestDatabaseB)
	instance.Status.Replication.PublishedDatabases = append(instance.Status.Replication.PublishedDatabases, seedTestDatabaseB)
	if err := r.Status().Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "starting the second seed")
	status := instance.Status.Replication
	if status.SeedID == seedID || !slices.Equal(status.Seed.Replicas[0].Databases, []string{seedTestDatabaseB}) ||
		!slices.Equal(status.Replicas[0].Databases, []string{testSecurityDatabase4, seedTestDatabase}) {
		t.Fatalf("second seed %q %+v, replica %+v; want only b.fdb, the replica keeping the others",
			status.SeedID, status.Seed, status.Replicas[0])
	}

	// The streaming target is only restarted once the primary is held.
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "waiting for the primary again")
	if !env.podExists(t, testReplica0) {
		t.Fatal("the streaming replica was restarted while the primary still served")
	}
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodHeld, false, status.SeedID))
	wantWaiting(t, r.reconcileReplicaSeed(ctx, instance, primarySTS), "restarting the replica")
	if env.podExists(t, testReplica0) || exists(filepath.Join(replicaRoot, replicaSeededMarkerName)) {
		t.Fatal("the target replica wasn't restarted with its seeded marker removed")
	}
}

// TestCopySeedResumes checks a copy reuses a verified copy left by an
// earlier attempt, clears the rest, and never renames a corrupt copy.
func TestCopySeedResumes(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding})
	env := newSeedTestEnv(t, instance, []string{testReplica0})
	writeFile(t, filepath.Join(env.primary, testSecurityDatabase4), "security")
	writeFile(t, filepath.Join(env.primary, seedTestDatabase), "database a")
	seedDir := filepath.Join(env.roots[testReplica0], replicaSeedDirName)
	if err := os.MkdirAll(seedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(seedDir, seedTestDatabase), "database a")
	writeFile(t, filepath.Join(seedDir, testSecurityDatabase4+".partial"), "secu")
	writeFile(t, filepath.Join(seedDir, replicaSeedManifestName), "stale\n")

	plan := seedCopy{namespace: resourceNamespace, primaryPod: seedTestPrimaryPod, seedID: seedTestID,
		targets:  []kubebirdv1.ReplicaSeedTarget{{Name: testReplica0, Databases: []string{testSecurityDatabase4, seedTestDatabase}}},
		shadowed: []string{seedTestDatabase, seedTestDatabaseB}}
	if err := env.r.copySeed(ctx, plan, map[string]*seedProgress{}); err != nil {
		t.Fatal(err)
	}
	// Only the shadowed databases this target is copied.
	if got := readFile(t, filepath.Join(seedDir, replicaSeedShadowsName)); got != seedTestDatabase {
		t.Errorf("shadows = %q, want %s alone", got, seedTestDatabase)
	}
	if cats := env.commands(binCat + " "); len(cats) != 1 || !strings.HasSuffix(cats[0], testSecurityDatabase4) {
		t.Errorf("relayed %v, want only the security database (a.fdb's copy is verified)", cats)
	}
	if got := readFile(t, filepath.Join(seedDir, testSecurityDatabase4)); got != "security" {
		t.Errorf("security database copy = %q", got)
	}
	if exists(filepath.Join(seedDir, testSecurityDatabase4+".partial")) {
		t.Error("partial copy left behind")
	}
	if got := readFile(t, filepath.Join(seedDir, replicaSeedManifestName)); got != testSecurityDatabase4+"\n"+seedTestDatabase+"\n" {
		t.Errorf("manifest = %q", got)
	}

	// A copy arriving corrupt is never renamed, and no manifest is written.
	if err := os.RemoveAll(seedDir); err != nil {
		t.Fatal(err)
	}
	fs := podFS{root: env.roots[testReplica0], mu: &env.mu, log: &env.log}
	truncating := func(ctx context.Context, query url.Values, opts remotecommand.StreamOptions) error {
		if slices.Contains(query["command"], replicaSeedReceiveScript) {
			received, err := io.ReadAll(opts.Stdin)
			if err != nil {
				return err
			}
			opts.Stdin = strings.NewReader(strings.ToUpper(string(received)))
		}
		return fs.handler()(ctx, query, opts)
	}
	r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
		seedTestPrimaryPod + "/" + replicaSeedContainerName: podFS{root: env.primary, mu: &env.mu, log: &env.log}.handler(),
		testReplica0 + "/" + replicaSeedContainerName:       truncating,
	})
	err := r.copySeed(ctx, plan, map[string]*seedProgress{})
	if err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("copySeed = %v, want a checksum mismatch", err)
	}
	if exists(filepath.Join(seedDir, testSecurityDatabase4)) || exists(filepath.Join(seedDir, replicaSeedManifestName)) {
		t.Error("a corrupt copy was renamed or a manifest written")
	}
}

// TestStartReplicaSeedWaits checks no seed starts before the primary and
// the replica pods are up, and the databases published.
func TestStartReplicaSeedWaits(t *testing.T) {
	const waitingToStart = "Waiting for the replica pod to start"
	ctx := context.Background()
	pending := kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStatePending}

	for name, tc := range map[string]struct {
		mutate  func(*kubebirdv1.Instance)
		sts     *appsv1.StatefulSet
		pod     *corev1.Pod
		member  *appsv1.StatefulSet // the replica's
		message string
	}{
		"primary rolling out": {sts: rolledOutStatefulSet(false), pod: seedTestPod(testReplica0, seedPodHeld, false, "")},
		"database not published": {
			mutate: func(i *kubebirdv1.Instance) {
				i.Status.Replication.PublishedDatabases = []string{testSecurityDatabase4}
			},
			sts: rolledOutStatefulSet(true), pod: seedTestPod(testReplica0, seedPodHeld, false, ""),
		},
		"database not created": {
			mutate: func(i *kubebirdv1.Instance) {
				i.Spec.Databases = append(i.Spec.Databases, kubebirdv1.DatabaseSpec{Name: seedTestDatabaseB})
			},
			sts: rolledOutStatefulSet(true), pod: seedTestPod(testReplica0, seedPodHeld, false, ""),
		},
		"upgrading": {
			mutate: func(i *kubebirdv1.Instance) { i.Status.Upgrade = &kubebirdv1.UpgradeStatus{} },
			sts:    rolledOutStatefulSet(true), pod: seedTestPod(testReplica0, seedPodHeld, false, ""),
		},
		"replica pod not up": {sts: rolledOutStatefulSet(true), pod: seedTestPod(testReplica0, seedPodStarting, false, ""),
			message: waitingToStart},
		"replica pod missing": {sts: rolledOutStatefulSet(true), message: waitingToStart},
		// Held on its member's old template (OnDelete), e.g. another
		// release's: restarted by rollOutdatedReplicas first.
		"replica pod outdated": {
			sts:     rolledOutStatefulSet(true),
			pod:     rolloutTestReplicaPod(testReplica0, rolloutCurrentRevision, false),
			member:  rolloutTestStatefulSet(&kubebirdv1.Instance{}, rolloutOld, 1, 0, false),
			message: waitingToStart,
		},
		"replica StatefulSet not caught up": {
			sts: rolledOutStatefulSet(true),
			pod: rolloutTestReplicaPod(testReplica0, rolloutUpdateRevision, false),
			member: func() *appsv1.StatefulSet {
				sts := rolloutTestStatefulSet(&kubebirdv1.Instance{}, rolloutOld, 1, 1, true)
				sts.Status.ObservedGeneration = 1
				return sts
			}(),
		},
	} {
		t.Run(name, func(t *testing.T) {
			instance := seedTestInstance([]string{seedTestDatabase}, pending)
			if tc.mutate != nil {
				tc.mutate(instance)
			}
			var objs []client.Object
			if tc.pod != nil {
				objs = append(objs, tc.pod)
			}
			if tc.member != nil {
				tc.member.Name, tc.member.Namespace = podMember(instance, testReplica0), instance.Namespace
				objs = append(objs, tc.member)
			}
			env := newSeedTestEnv(t, instance, []string{testReplica0}, objs...)
			if err := env.r.reconcileReplicaSeed(ctx, instance, tc.sts); err != nil {
				t.Fatal(err)
			}
			status := instance.Status.Replication
			if status.Seed != nil || status.SeedID != "" || status.Replicas[0].State != kubebirdv1.ReplicaStatePending {
				t.Fatalf("seed started: %+v", status)
			}
			if tc.message != "" && !strings.Contains(status.Replicas[0].Message, tc.message) {
				t.Errorf("message = %q, want %q", status.Replicas[0].Message, tc.message)
			}
		})
	}
}

// TestStartReplicaSeedKeepsFailedReason checks a Failed replica waiting for
// its pod keeps the reason it failed.
func TestStartReplicaSeedKeepsFailedReason(t *testing.T) {
	const reason = "Missed the primary's changes to a.fdb: lost"
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateFailed, Message: reason})
	env := newSeedTestEnv(t, instance, []string{testReplica0})
	if err := env.r.reconcileReplicaSeed(context.Background(), instance, rolledOutStatefulSet(true)); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[0]; got.State != kubebirdv1.ReplicaStateFailed || got.Message != reason {
		t.Fatalf("replica = %+v, want Failed with %q", got, reason)
	}
}

// TestFinishReplicaSeedAfterWindow checks a seed whose done marker was
// written, but not recorded, finishes from what the replicas hold: one
// seeded by it streams, one that isn't fails, to be seeded again.
func TestFinishReplicaSeedAfterWindow(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: kubebirdv1.ReplicaStateSeeding})
	all := []string{testSecurityDatabase4, seedTestDatabase}
	instance.Status.Replication.SeedID = seedTestID
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{
		{Name: testReplica0, Databases: all}, {Name: testReplica1, Databases: all},
	}}
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(seedTestPrimaryPod, seedPodServing, false, seedTestID),
		seedTestPod(testReplica0, seedPodServing, false, ""),
		seedTestPod(testReplica1, seedPodServing, false, ""))
	writeFile(t, filepath.Join(env.roots[testReplica0], replicaSeededMarkerName), seedTestID)
	writeFile(t, filepath.Join(env.roots[testReplica1], replicaSeededMarkerName), "older")

	// The end of the window is recorded first, then the seed finishes once
	// the primary is ready.
	wantWaiting(t, env.r.reconcileReplicaSeed(ctx, instance, rolledOutStatefulSet(false)), "recording the release")
	if seed := instance.Status.Replication.Seed; seed == nil || !seed.Released {
		t.Fatalf("seed = %+v, want it released", seed)
	}
	env.setPod(t, seedTestPod(seedTestPrimaryPod, seedPodServing, true, seedTestID))
	if err := env.r.reconcileReplicaSeed(ctx, instance, rolledOutStatefulSet(true)); err != nil {
		t.Fatal(err)
	}
	status := instance.Status.Replication
	if status.Seed != nil || status.Replicas[0].State != kubebirdv1.ReplicaStateStreaming ||
		status.Replicas[1].State != kubebirdv1.ReplicaStateFailed || instance.Status.Replicas != 1 {
		t.Fatalf("seed %+v, replicas %+v, status.replicas %d; want test-1-0 streaming, -1 failed",
			status.Seed, status.Replicas, instance.Status.Replicas)
	}
	if !env.podExists(t, testReplica1) {
		t.Error("a replica was restarted although the copy window was over")
	}
}

// TestFinishReleasedSeedKeepsFailedTarget checks a target that missed
// changes once the primary served again (the seed released, see
// applyReplicationLogErrors) stays Failed when the seed finishes.
func TestFinishReleasedSeedKeepsFailedTarget(t *testing.T) {
	const reason = "Missed the primary's changes to a.fdb: lost"
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: kubebirdv1.ReplicaStateFailed, Message: reason})
	all := []string{testSecurityDatabase4, seedTestDatabase}
	instance.Status.Replication.SeedID = seedTestID
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Released: true, Replicas: []kubebirdv1.ReplicaSeedTarget{
		{Name: testReplica0, Databases: all}, {Name: testReplica1, Databases: all},
	}}
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(seedTestPrimaryPod, seedPodServing, true, seedTestID),
		seedTestPod(testReplica0, seedPodServing, true, ""),
		seedTestPod(testReplica1, seedPodServing, true, ""))
	writeFile(t, filepath.Join(env.roots[testReplica0], replicaSeededMarkerName), seedTestID)
	writeFile(t, filepath.Join(env.roots[testReplica1], replicaSeededMarkerName), seedTestID)

	if err := env.r.reconcileReplicaSeed(context.Background(), instance, rolledOutStatefulSet(true)); err != nil {
		t.Fatal(err)
	}
	status := instance.Status.Replication
	if status.Seed != nil || status.Replicas[0].State != kubebirdv1.ReplicaStateStreaming ||
		status.Replicas[1].State != kubebirdv1.ReplicaStateFailed || status.Replicas[1].Message != reason ||
		instance.Status.Replicas != 1 {
		t.Fatalf("seed %+v, replicas %+v, status.replicas %d; want test-1-0 streaming, -1 still failed",
			status.Seed, status.Replicas, instance.Status.Replicas)
	}
}

// TestReplicaSeedInProgress checks when the Instance reports the Seeding
// phase.
func TestReplicaSeedInProgress(t *testing.T) {
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding})
	if replicaSeedInProgress(instance) {
		t.Fatal("in progress without a seed")
	}
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{{Name: testReplica0}}}
	if !replicaSeedInProgress(instance) {
		t.Fatal("not in progress with a seed")
	}
	instance.Spec.Replicas = 0
	if replicaSeedInProgress(instance) {
		t.Fatal("in progress with replicas: 0")
	}
}

// TestReplicaSeedDropsScaledDownTargets checks a target scaled away during
// a seed leaves it.
func TestReplicaSeedDropsScaledDownTargets(t *testing.T) {
	ctx := context.Background()
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding})
	instance.Status.Replication.SeedID = seedTestID
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{
		{Name: testReplica0, Databases: []string{seedTestDatabase}}, {Name: testReplica1, Databases: []string{seedTestDatabase}},
	}}
	env := newSeedTestEnv(t, instance, []string{testReplica0})
	wantWaiting(t, env.r.reconcileReplicaSeed(ctx, instance, rolledOutStatefulSet(false)), "dropping a target")
	if targets := instance.Status.Replication.Seed.Replicas; len(targets) != 1 || targets[0].Name != testReplica0 {
		t.Errorf("targets = %+v, want test-1-0 only", targets)
	}
}

func TestReleaseStaleSeedHold(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		replicas int32
		seedID   string
		pod      *corev1.Pod
		restart  bool
	}{
		"scaled to 0":      {pod: seedTestPod(seedTestPrimaryPod, seedPodHeld, false, seedTestID), restart: true},
		"another seed":     {replicas: 1, seedID: "other", pod: seedTestPod(seedTestPrimaryPod, seedPodHeld, false, seedTestID), restart: true},
		"current seed":     {replicas: 1, seedID: seedTestID, pod: seedTestPod(seedTestPrimaryPod, seedPodHeld, false, seedTestID)},
		"serving":          {pod: seedTestPod(seedTestPrimaryPod, seedPodServing, true, seedTestID)},
		"no pod":           {},
		"held, no replica": {replicas: 0, pod: seedTestPod(seedTestPrimaryPod, seedPodStarting, false, seedTestID)},
	} {
		t.Run(name, func(t *testing.T) {
			instance := replicationTestInstance(tc.replicas)
			instance.Status.Replication = &kubebirdv1.ReplicationStatus{SeedID: tc.seedID}
			var objs []client.Object
			if tc.pod != nil {
				objs = append(objs, tc.pod)
			}
			env := newSeedTestEnv(t, instance, nil, objs...)
			if err := env.r.releaseStaleSeedHold(ctx, instance); err != nil {
				t.Fatal(err)
			}
			if tc.pod != nil && env.podExists(t, seedTestPrimaryPod) == tc.restart {
				t.Errorf("pod restarted: %v, want %v", !env.podExists(t, seedTestPrimaryPod), tc.restart)
			}
		})
	}
}

func TestMutateStatefulSetWithoutReplicaSeed(t *testing.T) {
	instance := replicationTestInstance(1, seedTestDatabase)
	r := replicationTestReconciler(t, instance)
	sts := replicationTestStatefulSet(t, r, instance)
	for _, c := range sts.Spec.Template.Spec.InitContainers {
		if c.Name == replicaSeedContainerName {
			t.Fatal("replica-seed init container without a seed")
		}
	}
	if _, ok := sts.Spec.Template.Annotations[replicaSeedIDAnnotationKey]; ok {
		t.Fatal("seed ID annotation without a seed")
	}

	// Scaled to 0, a seed ID left in status doesn't hold the primary.
	instance.Spec.Replicas = 0
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{SeedID: seedTestID}
	sts = replicationTestStatefulSet(t, r, instance)
	if len(sts.Spec.Template.Spec.InitContainers) != 1 {
		t.Fatalf("init containers = %+v, want security-database-init only", sts.Spec.Template.Spec.InitContainers)
	}
}

func TestReplicaStatefulSetSeedInitContainer(t *testing.T) {
	instance := replicaTestInstance(1)
	r := replicationTestReconciler(t, instance)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaMember, Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	inits := sts.Spec.Template.Spec.InitContainers[1:] // After the fencing sidecar.
	if len(inits) != 2 || inits[0].Name != securityDatabaseInitContainerName || inits[1].Name != replicaSeedContainerName {
		t.Fatalf("init containers = %+v, want security-database-init then replica-seed", inits)
	}
	if inits[1].Command[2] != replicaSeedScript(false) || len(inits[1].VolumeMounts) != 1 ||
		inits[1].VolumeMounts[0].MountPath != primaryDataMountPath || inits[1].VolumeMounts[0].ReadOnly {
		t.Errorf("replica-seed = %+v, want the seed script with the data volume writable", inits[1])
	}
}

// dropTestStubs writes stub gfix and isql into a new directory and
// returns it: gfix logs its arguments to $STUB_DIR/gfix.log, isql logs its
// arguments and stdin to $STUB_DIR/isql.log, then removes the database
// file named by its last argument ("localhost:<path>"), or fails when
// STUB_FAIL_ISQL is set.
func dropTestStubs(t *testing.T) string {
	t.Helper()
	bin := t.TempDir()
	stubs := map[string]string{
		binGfix: `echo "$@" >> "$STUB_DIR/gfix.log"
exit 1
`,
		binIsql: `echo "$@" >> "$STUB_DIR/isql.log"
cat >> "$STUB_DIR/isql.log"
[ -z "$STUB_FAIL_ISQL" ] || { echo "object is in use" >&2; exit 1; }
for last; do :; done
rm "${last#localhost:}"
`,
	}
	for name, body := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return bin
}

// TestDropReplicaDatabases checks a database dropped on the primary is
// dropped from every ready replica through its server, after disconnecting
// whatever is attached, and stays listed on a replica that isn't ready.
func TestDropReplicaDatabases(t *testing.T) {
	ctx := context.Background()
	held := []string{testSecurityDatabase4, seedTestDatabase, seedTestDatabaseB}
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming, Databases: held},
		kubebirdv1.ReplicaStatus{Name: testReplica1, State: kubebirdv1.ReplicaStateStreaming, Databases: held})
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(testReplica0, seedPodServing, true, ""),
		seedTestPod(testReplica1, seedPodServing, false, ""))
	stubDir := t.TempDir()
	t.Setenv("PATH", dropTestStubs(t)+":"+os.Getenv("PATH"))
	t.Setenv("STUB_DIR", stubDir)
	dropped := filepath.Join(env.roots[testReplica0], seedTestDatabaseB)
	writeFile(t, dropped, "b")
	writeFile(t, filepath.Join(env.roots[testReplica0], seedTestDatabase), "a")

	if err := env.r.dropReplicaDatabases(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if exists(dropped) || !exists(filepath.Join(env.roots[testReplica0], seedTestDatabase)) {
		t.Fatalf("b.fdb kept: %v, a.fdb kept: %v; want only b.fdb dropped", exists(dropped),
			exists(filepath.Join(env.roots[testReplica0], seedTestDatabase)))
	}
	if got := readFile(t, filepath.Join(stubDir, "gfix.log")); got != "-shut single -force 0 -user SYSDBA -password "+
		replicationTestPassword+" localhost:"+dropped+"\n" {
		t.Errorf("gfix calls = %q, want one shutdown of b.fdb", got)
	}
	if got := readFile(t, filepath.Join(stubDir, "isql.log")); !strings.Contains(got, "DROP DATABASE;") {
		t.Errorf("isql calls = %q, want a DROP DATABASE", got)
	}
	replicas := instance.Status.Replication.Replicas
	if !slices.Equal(replicas[0].Databases, []string{testSecurityDatabase4, seedTestDatabase}) {
		t.Errorf("ready replica's databases = %v, want b.fdb forgotten", replicas[0].Databases)
	}
	if !slices.Equal(replicas[1].Databases, held) {
		t.Errorf("unready replica's databases = %v, want b.fdb kept until it's ready", replicas[1].Databases)
	}

	// Once ready: already gone from its volume, so only forgotten.
	env.setPod(t, seedTestPod(testReplica1, seedPodServing, true, ""))
	if err := env.r.dropReplicaDatabases(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[1].Databases; slices.Contains(got, seedTestDatabaseB) {
		t.Errorf("databases = %v, want b.fdb forgotten", got)
	}
	if got := readFile(t, filepath.Join(stubDir, "gfix.log")); strings.Count(got, "\n") != 1 {
		t.Errorf("gfix ran for a database already gone: %q", got)
	}
}

func TestDropReplicaDatabasesFails(t *testing.T) {
	ctx := context.Background()
	held := []string{testSecurityDatabase4, seedTestDatabaseB}
	instance := seedTestInstance(nil,
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming, Databases: held})
	env := newSeedTestEnv(t, instance, []string{testReplica0}, seedTestPod(testReplica0, seedPodServing, true, ""))
	t.Setenv("PATH", dropTestStubs(t)+":"+os.Getenv("PATH"))
	t.Setenv("STUB_DIR", t.TempDir())
	t.Setenv("STUB_FAIL_ISQL", "1")
	writeFile(t, filepath.Join(env.roots[testReplica0], seedTestDatabaseB), "b")

	err := env.r.dropReplicaDatabases(ctx, instance)
	if err == nil || !strings.Contains(err.Error(), "object is in use") {
		t.Fatalf("dropReplicaDatabases = %v, want isql's failure", err)
	}
	if !slices.Equal(instance.Status.Replication.Replicas[0].Databases, held) {
		t.Errorf("databases = %v, want b.fdb kept for a retry", instance.Status.Replication.Replicas[0].Databases)
	}
}

// TestReplicaCopiesOfRecreatedDatabases checks a database created again
// under a dropped one's name is seeded again rather than taken for the
// old copy, and a full reseed keeps the databases still to be dropped.
func TestReplicaCopiesOfRecreatedDatabases(t *testing.T) {
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateStreaming,
			Databases: []string{testSecurityDatabase4, seedTestDatabase, seedTestDatabaseB}})
	if got := droppedReplicaDatabases(instance, instance.Status.Replication.Replicas[0].Databases); !slices.Equal(got,
		[]string{seedTestDatabaseB}) {
		t.Errorf("dropped = %v, want b.fdb", got)
	}
	forgetReplicaCopies(instance, seedTestDatabase)
	replica := instance.Status.Replication.Replicas[0]
	if !slices.Equal(replica.Databases, []string{testSecurityDatabase4, seedTestDatabaseB}) {
		t.Errorf("databases = %v, want a.fdb forgotten, b.fdb kept to be dropped", replica.Databases)
	}
	if got := replicaSeedDatabases(instance, replica); !slices.Equal(got, []string{seedTestDatabase}) {
		t.Errorf("seed databases = %v, want a.fdb seeded again", got)
	}

	// A failed replica is seeded with everything, b.fdb still to drop.
	ctx := context.Background()
	instance.Status.Replication.Replicas[0].State = kubebirdv1.ReplicaStateFailed
	env := newSeedTestEnv(t, instance, []string{testReplica0}, seedTestPod(testReplica0, seedPodHeld, false, ""))
	wantWaiting(t, env.r.reconcileReplicaSeed(ctx, instance, rolledOutStatefulSet(true)), "starting the seed")
	if got := instance.Status.Replication.Replicas[0].Databases; !slices.Equal(got, []string{seedTestDatabaseB}) {
		t.Errorf("databases while reseeding = %v, want only b.fdb, still to drop", got)
	}
	seeded := map[string]bool{testReplica0: true}
	if err := env.r.finishReplicaSeed(ctx, instance, seeded); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[0].Databases; !slices.Equal(got,
		[]string{testSecurityDatabase4, seedTestDatabase, seedTestDatabaseB}) {
		t.Errorf("databases after the seed = %v, want the seeded ones then b.fdb, still to drop", got)
	}
}

func TestFindInstanceForPod(t *testing.T) {
	pod := func(labels map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: resourceNamespace, Labels: labels}}
	}
	for name, tc := range map[string]struct {
		pod  *corev1.Pod
		want bool
	}{
		"firebird": {pod: pod(firebirdPodSelector(testScheduleInstanceName)), want: true},
		"replica": {pod: pod(memberPodLabels(&kubebirdv1.Instance{ObjectMeta: metav1.ObjectMeta{Name: testScheduleInstanceName}},
			testScheduleInstanceName+"-1", roleReplica)), want: true},
		"backup job":  {pod: pod(labelsForInstance(testScheduleInstanceName))},
		"unlabelled":  {pod: pod(nil)},
		"other owner": {pod: pod(map[string]string{firebirdComponentLabelKey: firebirdComponentValue})},
	} {
		t.Run(name, func(t *testing.T) {
			requests := findInstanceForPod(context.Background(), tc.pod)
			if !tc.want {
				if len(requests) != 0 {
					t.Fatalf("requests = %v, want none", requests)
				}
				return
			}
			if len(requests) != 1 || requests[0].Name != testScheduleInstanceName || requests[0].Namespace != resourceNamespace {
				t.Fatalf("requests = %v, want default/test", requests)
			}
		})
	}
}

func TestFormatBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1536: "1.5 KiB", 3 << 20: "3.0 MiB", 5 << 30: "5.0 GiB"} {
		if got := formatBytes(n); got != want {
			t.Errorf("formatBytes(%d) = %q, want %q", n, got, want)
		}
	}
}

// TestCopySeedRemovesStaleDatabases checks a full seed removes the database
// files the primary no longer replicates from the replica, keeping hidden
// files and directories, and a partial one (a database added to a
// streaming replica) removes nothing.
func TestCopySeedRemovesStaleDatabases(t *testing.T) {
	ctx := context.Background()
	const stale, added = "dropped.fdb", "c.fdb"
	instance := seedTestInstance([]string{seedTestDatabase, added},
		kubebirdv1.ReplicaStatus{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding})
	env := newSeedTestEnv(t, instance, []string{testReplica0})
	for _, name := range []string{testSecurityDatabase4, seedTestDatabase, added} {
		writeFile(t, filepath.Join(env.primary, name), "primary "+name)
	}
	replica := env.roots[testReplica0]
	writeFile(t, filepath.Join(replica, testSecurityDatabase4), "old security")
	writeFile(t, filepath.Join(replica, stale), "stale")
	writeFile(t, filepath.Join(replica, "name with spaces.fdb"), "stale too")
	writeFile(t, filepath.Join(replica, replicaSeededMarkerName), "seed")
	if err := os.MkdirAll(filepath.Join(replica, "lost+found"), 0o755); err != nil {
		t.Fatal(err)
	}
	replicated := []string{testSecurityDatabase4, seedTestDatabase, added}

	// Partial: c.fdb added to a streaming replica.
	plan := seedCopy{namespace: resourceNamespace, primaryPod: seedTestPrimaryPod, seedID: seedTestID, replicated: replicated,
		targets: []kubebirdv1.ReplicaSeedTarget{{Name: testReplica0, Databases: []string{added}}}}
	if err := env.r.copySeed(ctx, plan, map[string]*seedProgress{}); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(replica, stale)) {
		t.Fatal("a partial seed removed a database file")
	}

	// Full: every replicated database.
	plan.targets[0].Databases = replicated
	if err := env.r.copySeed(ctx, plan, map[string]*seedProgress{}); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{
		stale: false, "name with spaces.fdb": false,
		testSecurityDatabase4: true, replicaSeededMarkerName: true, "lost+found": true,
	} {
		if got := exists(filepath.Join(replica, name)); got != want {
			t.Errorf("%s exists = %v after a full seed, want %v", name, got, want)
		}
	}
	if got := readFile(t, filepath.Join(replica, replicaSeedDirName, replicaSeedManifestName)); got != strings.Join(replicated, "\n")+"\n" {
		t.Errorf("manifest = %q", got)
	}
}
