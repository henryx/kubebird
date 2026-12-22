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
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	testPrimaryMember  = "test-0"
	testReplicaMember  = "test-1"
	testReplicaMember2 = "test-2"
	testReplicaMember3 = "test-3"
	testMembersService = "test-members"
	testReplicaAliases = "test-replica-aliases"
)

func replicaTestInstance(replicas int32) *kubebirdv1.Instance {
	instance := replicationTestInstance(replicas, streamingTestDatabaseA)
	instance.UID = "test-uid"
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{{Name: streamingTestDatabaseA}}
	instance.Spec.Storage.Primary = kubebirdv1.StorageVolumeSpec{Class: "fast", Size: apiresource.MustParse("3Gi")}
	return instance
}

func TestMutateReplicaStatefulSet(t *testing.T) {
	instance := replicaTestInstance(2)
	instance.Spec.Affinity = testAntiAffinity(instance.Name)
	r := replicationTestReconciler(t, instance)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaMember, Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	if *sts.Spec.Replicas != 1 || sts.Spec.ServiceName != testMembersService {
		t.Errorf("replicas %d, service %q; want 1, %s", *sts.Spec.Replicas, sts.Spec.ServiceName, testMembersService)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
		t.Errorf("update strategy = %q, want OnDelete", sts.Spec.UpdateStrategy.Type)
	}
	// The selector is role-neutral: a promotion only changes the template.
	selector := sts.Spec.Selector.MatchLabels
	if selector[memberLabelKey] != testReplicaMember || selector[firebirdComponentLabelKey] != "" || selector[roleLabelKey] != "" {
		t.Errorf("selector = %v, want the member label and no role", selector)
	}
	labels := sts.Spec.Template.Labels
	if labels[firebirdComponentLabelKey] != replicaComponentValue || labels[roleLabelKey] != roleReplica ||
		labels[serverLabelKey] != serverLabelValue || labels[memberLabelKey] != testReplicaMember {
		t.Errorf("pod labels = %v, want the replica component and role, the server and member labels", labels)
	}
	if len(sts.Spec.VolumeClaimTemplates) != 0 || sts.Spec.PersistentVolumeClaimRetentionPolicy != nil {
		t.Errorf("volumeClaimTemplates %+v, retention %+v; want none: the member's PVCs are explicit",
			sts.Spec.VolumeClaimTemplates, sts.Spec.PersistentVolumeClaimRetentionPolicy)
	}

	pod := sts.Spec.Template.Spec
	firebird := pod.Containers[0]
	for _, env := range firebird.Env {
		if env.Name == "FIREBIRD_ROOT_PASSWORD" {
			t.Error("a replica sets FIREBIRD_ROOT_PASSWORD, which makes the image's entrypoint fail on a replica security database")
		}
	}
	if !strings.Contains(strings.Join(firebird.ReadinessProbe.Exec.Command, " "), replicaSeededMarker) {
		t.Errorf("readiness probe = %+v, want the seeded marker", firebird.ReadinessProbe)
	}
	if firebird.LivenessProbe.TCPSocket == nil || firebird.LivenessProbe.TCPSocket.Port.IntValue() != firebirdPort {
		t.Errorf("liveness probe = %+v, want TCP %d", firebird.LivenessProbe, firebirdPort)
	}
	if pod.Volumes[0].PersistentVolumeClaim == nil || pod.Volumes[0].PersistentVolumeClaim.ClaimName != testReplicaMember+"-data" {
		t.Errorf("volumes = %+v, want the member's data PVC first", pod.Volumes)
	}
	if pod.Volumes[1].ConfigMap == nil || pod.Volumes[1].ConfigMap.Name != testReplicaAliases {
		t.Errorf("volumes = %+v, want the test-replica-aliases ConfigMap", pod.Volumes)
	}
	if pod.Affinity == nil || pod.Affinity == instance.Spec.Affinity {
		t.Errorf("affinity = %+v, want a copy of spec.affinity", pod.Affinity)
	}

	// Once created, the immutable fields aren't touched again.
	sts.CreationTimestamp = metav1.Now()
	sts.Spec.ServiceName = "unchanged"
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	if sts.Spec.ServiceName != "unchanged" {
		t.Error("an existing StatefulSet's serviceName changed")
	}
}

func TestReplicaStorageOverride(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	r := replicationTestReconciler(t, instance)
	pvc := &corev1.PersistentVolumeClaim{}

	// Each replica's data PVC defaults to storage.primary...
	if _, err := r.reconcileReplicaMembers(ctx, instance, []string{testReplicaMember}, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKey{Name: testReplicaMember + "-data", Namespace: instance.Namespace}, pvc); err != nil {
		t.Fatal(err)
	}
	if *pvc.Spec.StorageClassName != "fast" || !pvc.Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("3Gi")) ||
		pvc.Labels[memberLabelKey] != testReplicaMember || len(pvc.OwnerReferences) != 0 {
		t.Errorf("PVC = %+v, want fast, 3Gi, labelled with its member and not owned", pvc)
	}

	// ...or comes from replication.storage.
	instance.Spec.Replication.Storage = &kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("9Gi")}
	if _, err := r.reconcileReplicaMembers(ctx, instance, []string{testReplicaMember2}, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKey{Name: testReplicaMember2 + "-data", Namespace: instance.Namespace}, pvc); err != nil {
		t.Fatal(err)
	}
	if pvc.Spec.StorageClassName != nil || !pvc.Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("9Gi")) {
		t.Errorf("PVC = %+v, want the default class and 9Gi", pvc.Spec)
	}
}

func TestReplicaAliasesAndServices(t *testing.T) {
	instance := replicaTestInstance(1)
	r := replicationTestReconciler(t, instance)

	if got := aliasesConfig(instance, false); !strings.Contains(got, "RemoteAccess = false") {
		t.Errorf("primary aliases = %q, want security.db local only", got)
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateReplicaAliasesConfigMap(cm, instance); err != nil {
		t.Fatal(err)
	}
	if got := cm.Data[aliasesConfigMapKey]; !strings.Contains(got, "a.fdb = /var/lib/firebird/data/a.fdb") ||
		!strings.Contains(got, "RemoteAccess = true") {
		t.Errorf("replica aliases = %q, want the primary's with security.db reachable remotely", got)
	}

	headless := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateMembersService(headless, instance); err != nil {
		t.Fatal(err)
	}
	if headless.Spec.ClusterIP != corev1.ClusterIPNone || !headless.Spec.PublishNotReadyAddresses ||
		headless.Spec.Selector[serverLabelKey] != serverLabelValue || headless.Spec.Selector[roleLabelKey] != "" {
		t.Errorf("headless Service = %+v, want headless, publishing every not-ready member whatever its role", headless.Spec)
	}

	readOnly := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateReplicaReadOnlyService(readOnly, instance); err != nil {
		t.Fatal(err)
	}
	if readOnly.Spec.Type != corev1.ServiceTypeClusterIP || readOnly.Spec.Ports[0].Port != firebirdPort ||
		readOnly.Spec.Selector[roleLabelKey] != roleReplica {
		t.Errorf("read-only Service = %+v, want ClusterIP on 3050 selecting the replicas", readOnly.Spec)
	}
	instance.Spec.Replication.Service = kubebirdv1.ServiceSpec{Type: corev1.ServiceTypeNodePort, Port: 3051}
	if err := r.mutateReplicaReadOnlyService(readOnly, instance); err != nil {
		t.Fatal(err)
	}
	if readOnly.Spec.Type != corev1.ServiceTypeNodePort || readOnly.Spec.Ports[0].Port != 3051 {
		t.Errorf("read-only Service = %+v, want NodePort on 3051", readOnly.Spec)
	}
}

func TestReconcileReplicas(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(2)
	r := replicationTestReconciler(t, instance, instance)
	key := func(name string) client.ObjectKey { return client.ObjectKey{Name: name, Namespace: instance.Namespace} }
	replicaSide := func(members ...string) map[string]client.Object {
		objects := map[string]client.Object{
			testReplicaAliases: &corev1.ConfigMap{},
			"test-ro":          &corev1.Service{},
			testMembersService: &corev1.Service{},
		}
		for _, member := range members {
			objects[member] = &appsv1.StatefulSet{}
			objects[member+"-data"] = &corev1.PersistentVolumeClaim{}
		}
		return objects
	}

	if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
		t.Fatal(err)
	}
	for name, obj := range replicaSide(testReplicaMember, testReplicaMember2) {
		if err := r.Get(ctx, key(name), obj); err != nil {
			t.Errorf("%T %s: %v", obj, name, err)
		}
	}
	replicas := instance.Status.Replication.Replicas
	if len(replicas) != 2 || replicas[0].Name != testReplica0 || replicas[1].Name != testReplica1 ||
		replicas[0].State != kubebirdv1.ReplicaStatePending {
		t.Errorf("status.replication.replicas = %+v, want test-1-0 and test-2-0 Pending", replicas)
	}

	// A streaming replica keeps its state and counts in status.replicas;
	// scaling down drops the entries beyond the new count, and their
	// member's StatefulSet and PVC.
	instance.Status.Replication.Replicas[0].State = kubebirdv1.ReplicaStateStreaming
	if err := r.Status().Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	// Spec changes are stored too: Status().Update reads the stored
	// object back into instance.
	instance.Spec.Replicas = 1
	if err := r.Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
		t.Fatal(err)
	}
	replicas = instance.Status.Replication.Replicas
	if len(replicas) != 1 || replicas[0].State != kubebirdv1.ReplicaStateStreaming || instance.Status.Replicas != 1 {
		t.Errorf("after scaling to 1: replicas %+v, status.replicas %d; want one streaming", replicas, instance.Status.Replicas)
	}
	for name, obj := range map[string]client.Object{
		testReplicaMember2: &appsv1.StatefulSet{}, testReplicaMember2 + "-data": &corev1.PersistentVolumeClaim{},
	} {
		if err := r.Get(ctx, key(name), obj); !apierrors.IsNotFound(err) {
			t.Errorf("%T %s still there after scaling to 1 (err %v)", obj, name, err)
		}
	}
	if err := r.Get(ctx, key(testReplicaMember), &appsv1.StatefulSet{}); err != nil {
		t.Errorf("the remaining member's StatefulSet: %v", err)
	}

	// Scaled to 0: everything replica-side goes, the primary's PVC stays.
	primaryPVC := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: testPrimaryMember + "-data",
		Namespace: instance.Namespace, Labels: map[string]string{instanceLabelKey: instance.Name, memberLabelKey: testPrimaryMember}}}
	if err := r.Create(ctx, primaryPVC); err != nil {
		t.Fatal(err)
	}
	instance.Spec.Replicas = 0
	if err := r.Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
			t.Fatal(err)
		}
	}
	for name, obj := range replicaSide(testReplicaMember) {
		if err := r.Get(ctx, key(name), obj); !apierrors.IsNotFound(err) {
			t.Errorf("%T %s still there after scaling to 0 (err %v)", obj, name, err)
		}
	}
	if err := r.Get(ctx, key(primaryPVC.Name), &corev1.PersistentVolumeClaim{}); err != nil {
		t.Errorf("the primary's PVC: %v", err)
	}
	if instance.Status.Replicas != 0 {
		t.Errorf("status.replicas = %d after scaling to 0, want 0", instance.Status.Replicas)
	}
}

// TestReplicaSecurityDatabaseInitScript runs the script under sh with its
// paths moved into a temporary directory.
func TestReplicaSecurityDatabaseInitScript(t *testing.T) {
	instance := replicaTestInstance(1)
	dir := t.TempDir()
	dst := filepath.Join(dir, "security4.fdb")
	src := filepath.Join(dir, "default.fdb")
	if err := os.WriteFile(src, []byte("image-default"), 0o600); err != nil {
		t.Fatal(err)
	}
	script := strings.NewReplacer(
		securityDatabasePath(instance), dst,
		securityDatabaseImageDefaultPath(instance), src,
	).Replace(replicaSecurityDatabaseInitScript(instance))

	run := func() {
		t.Helper()
		if output, err := exec.Command("sh", "-c", script).CombinedOutput(); err != nil {
			t.Fatalf("script failed: %v: %s", err, output)
		}
	}
	run()
	if got, _ := os.ReadFile(dst); string(got) != "image-default" {
		t.Errorf("security database = %q, want the image default", got)
	}
	// An existing one (e.g. seeded from the primary) is left alone.
	if err := os.WriteFile(dst, []byte("seeded"), 0o600); err != nil {
		t.Fatal(err)
	}
	run()
	if got, _ := os.ReadFile(dst); string(got) != "seeded" {
		t.Errorf("security database = %q, want the existing one kept", got)
	}
}

// TestRollOutdatedReplicas checks that replica pods left on an older
// revision of their member's StatefulSet (OnDelete) are restarted one at a
// time, the last member first, a streaming one waited for until it's back
// and ready, and that nothing is restarted while a seed runs.
func TestRollOutdatedReplicas(t *testing.T) {
	ctx := context.Background()
	instance := syncRolloutTestInstance(rolloutOld, kubebirdv1.ReplicaStateStreaming, kubebirdv1.ReplicaStateStreaming)
	sets := rolloutTestReplicaSets(instance, rolloutOld, 2, true)
	env := newSeedTestEnv(t, instance, nil,
		rolloutTestReplicaPod(testReplica0, rolloutCurrentRevision, true),
		rolloutTestReplicaPod(testReplica1, rolloutCurrentRevision, true))
	r := env.r

	// A seed running: left alone.
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{}
	if err := r.rollOutdatedReplicas(ctx, instance, sets); err != nil {
		t.Fatal(err)
	}
	if !env.podExists(t, testReplica0) || !env.podExists(t, testReplica1) {
		t.Fatal("a replica restarted during a seed")
	}
	instance.Status.Replication.Seed = nil

	if err := r.rollOutdatedReplicas(ctx, instance, sets); err != nil {
		t.Fatal(err)
	}
	if env.podExists(t, testReplica1) || !env.podExists(t, testReplica0) {
		t.Fatalf("want %s restarted first, alone", testReplica1)
	}
	// Never waits, but restarts nothing else until the first is back.
	if err := r.rollOutdatedReplicas(ctx, instance, sets); err != nil {
		t.Fatal(err)
	}
	if !env.podExists(t, testReplica0) {
		t.Fatalf("%s restarted while %s was missing", testReplica0, testReplica1)
	}
	env.setPod(t, rolloutTestReplicaPod(testReplica1, rolloutUpdateRevision, false))
	if err := r.rollOutdatedReplicas(ctx, instance, sets); err != nil {
		t.Fatal(err)
	}
	if !env.podExists(t, testReplica0) {
		t.Fatalf("%s restarted before %s was back and ready", testReplica0, testReplica1)
	}
	env.setPod(t, rolloutTestReplicaPod(testReplica1, rolloutUpdateRevision, true))
	if err := r.rollOutdatedReplicas(ctx, instance, sets); err != nil {
		t.Fatal(err)
	}
	if env.podExists(t, testReplica0) {
		t.Fatalf("%s not restarted once %s was ready", testReplica0, testReplica1)
	}
}

// TestReconcileReplicaMembersWaitsForDeletedPVC checks a member added back
// while its old data PVC is still being deleted waits for it to go, rather
// than creating a StatefulSet whose pod could never start.
func TestReconcileReplicaMembersWaitsForDeletedPVC(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	old := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: testReplicaMember + "-data",
		Namespace: instance.Namespace, Finalizers: []string{"kubernetes.io/pvc-protection"}}}
	r := replicationTestReconciler(t, instance, old)
	if err := r.Delete(ctx, old); err != nil {
		t.Fatal(err)
	}
	_, err := r.reconcileReplicaMembers(ctx, instance, []string{testReplicaMember}, nil)
	wantWaiting(t, err, "old PVC being deleted")
	if err := r.Get(ctx, client.ObjectKey{Name: testReplicaMember, Namespace: instance.Namespace}, &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Errorf("StatefulSet created on a PVC being deleted (err %v)", err)
	}
}

// TestReplicaMemberShadow checks every replica member carries its own
// shadow volume with spec.storage.shadow: a "<member>-shadow" PVC sized by
// it, mounted where the primary mounts its own in the replica-seed and
// firebird containers; and none without it. replicaShadowedDatabases lists
// the shadow: true databases only then.
func TestReplicaMemberShadow(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	instance.Spec.Databases = append(instance.Spec.Databases, kubebirdv1.DatabaseSpec{Name: "s.fdb", Shadow: true})
	r := replicationTestReconciler(t, instance)
	mounted := func(sts *appsv1.StatefulSet) []string {
		var where []string
		spec := sts.Spec.Template.Spec
		for _, c := range append(spec.InitContainers, spec.Containers...) {
			for _, m := range c.VolumeMounts {
				if m.Name == shadowVolumeName && m.MountPath == shadowDataMountPath {
					where = append(where, c.Name)
				}
			}
		}
		return where
	}

	sets, err := r.reconcileReplicaMembers(ctx, instance, []string{testReplicaMember}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := mounted(sets[0]); len(got) != 0 || replicaShadowedDatabases(instance) != nil {
		t.Errorf("without storage.shadow: shadow mounted in %v, shadowed %v; want none", got, replicaShadowedDatabases(instance))
	}

	instance.Spec.Storage.Shadow = &kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("2Gi")}
	if sets, err = r.reconcileReplicaMembers(ctx, instance, []string{testReplicaMember}, nil); err != nil {
		t.Fatal(err)
	}
	if got := mounted(sets[0]); !slices.Equal(got, []string{replicaSeedContainerName, containerName}) {
		t.Errorf("shadow mounted in %v, want replica-seed and firebird", got)
	}
	claim := ""
	for _, v := range sets[0].Spec.Template.Spec.Volumes {
		if v.Name == shadowVolumeName && v.PersistentVolumeClaim != nil {
			claim = v.PersistentVolumeClaim.ClaimName
		}
	}
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, client.ObjectKey{Name: testReplicaMember + "-shadow", Namespace: instance.Namespace}, pvc); err != nil {
		t.Fatal(err)
	}
	if claim != pvc.Name || !pvc.Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("2Gi")) ||
		pvc.Labels[memberLabelKey] != testReplicaMember {
		t.Errorf("shadow volume claim %q, PVC %+v; want the member's 2Gi shadow PVC, labelled with it", claim, pvc)
	}
	if got := replicaShadowedDatabases(instance); !slices.Equal(got, []string{"s.fdb"}) {
		t.Errorf("shadowed = %v, want s.fdb", got)
	}
}
