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
	testReplicaSTS     = "test-replica"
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

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaSTS, Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	if *sts.Spec.Replicas != 2 || sts.Spec.ServiceName != testReplicaSTS {
		t.Errorf("replicas %d, service %q; want 2, test-replica", *sts.Spec.Replicas, sts.Spec.ServiceName)
	}
	if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
		t.Errorf("pod management = %q, want Parallel", sts.Spec.PodManagementPolicy)
	}
	if got := sts.Spec.Selector.MatchLabels[firebirdComponentLabelKey]; got != replicaComponentValue {
		t.Errorf("selector component = %q, want %q", got, replicaComponentValue)
	}
	if got := sts.Spec.Template.Labels[firebirdComponentLabelKey]; got != replicaComponentValue {
		t.Errorf("pod component = %q, want %q", got, replicaComponentValue)
	}
	policy := sts.Spec.PersistentVolumeClaimRetentionPolicy
	if policy == nil || policy.WhenDeleted != appsv1.DeletePersistentVolumeClaimRetentionPolicyType ||
		policy.WhenScaled != appsv1.DeletePersistentVolumeClaimRetentionPolicyType {
		t.Errorf("PVC retention policy = %+v, want Delete/Delete", policy)
	}

	// Each replica's data PVC defaults to storage.primary.
	if len(sts.Spec.VolumeClaimTemplates) != 1 {
		t.Fatalf("volumeClaimTemplates = %+v, want one", sts.Spec.VolumeClaimTemplates)
	}
	claim := sts.Spec.VolumeClaimTemplates[0]
	if claim.Name != replicaDataVolumeName || *claim.Spec.StorageClassName != "fast" ||
		!claim.Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("3Gi")) {
		t.Errorf("volumeClaimTemplate = %+v, want data, fast, 3Gi", claim)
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
	if pod.Volumes[0].ConfigMap == nil || pod.Volumes[0].ConfigMap.Name != testReplicaAliases {
		t.Errorf("volumes = %+v, want the test-replica-aliases ConfigMap", pod.Volumes)
	}
	if pod.Affinity == nil || pod.Affinity == instance.Spec.Affinity {
		t.Errorf("affinity = %+v, want a copy of spec.affinity", pod.Affinity)
	}

	// Once created, the immutable fields aren't touched again.
	sts.CreationTimestamp = metav1.Now()
	instance.Spec.Replication.Storage = &kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("9Gi")}
	instance.Spec.Replicas = 3
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	if !sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("3Gi")) {
		t.Error("an existing StatefulSet's volumeClaimTemplates changed")
	}
	if *sts.Spec.Replicas != 3 {
		t.Errorf("replicas = %d after scaling, want 3", *sts.Spec.Replicas)
	}
}

func TestReplicaStorageOverride(t *testing.T) {
	instance := replicaTestInstance(1)
	instance.Spec.Replication.Storage = &kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("9Gi")}
	r := replicationTestReconciler(t, instance)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaSTS, Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	claim := sts.Spec.VolumeClaimTemplates[0]
	if claim.Spec.StorageClassName != nil || !claim.Spec.Resources.Requests.Storage().Equal(apiresource.MustParse("9Gi")) {
		t.Errorf("volumeClaimTemplate = %+v, want the default class and 9Gi", claim.Spec)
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
	if err := r.mutateReplicaHeadlessService(headless, instance); err != nil {
		t.Fatal(err)
	}
	if headless.Spec.ClusterIP != corev1.ClusterIPNone || !headless.Spec.PublishNotReadyAddresses ||
		headless.Spec.Selector[firebirdComponentLabelKey] != replicaComponentValue {
		t.Errorf("headless Service = %+v, want headless, publishing not-ready replicas", headless.Spec)
	}

	readOnly := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateReplicaReadOnlyService(readOnly, instance); err != nil {
		t.Fatal(err)
	}
	if readOnly.Spec.Type != corev1.ServiceTypeClusterIP || readOnly.Spec.Ports[0].Port != firebirdPort ||
		readOnly.Spec.Selector[firebirdComponentLabelKey] != replicaComponentValue {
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

	if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
		t.Fatal(err)
	}
	for name, obj := range map[string]client.Object{
		testReplicaSTS:     &appsv1.StatefulSet{},
		testReplicaAliases: &corev1.ConfigMap{},
		"test-ro":          &corev1.Service{},
	} {
		if err := r.Get(ctx, key(name), obj); err != nil {
			t.Errorf("%T %s: %v", obj, name, err)
		}
	}
	if err := r.Get(ctx, key(testReplicaSTS), &corev1.Service{}); err != nil {
		t.Errorf("headless Service: %v", err)
	}
	replicas := instance.Status.Replication.Replicas
	if len(replicas) != 2 || replicas[0].Name != testReplica0 || replicas[1].Name != testReplica1 ||
		replicas[0].State != kubebirdv1.ReplicaStatePending {
		t.Errorf("status.replication.replicas = %+v, want test-replica-0 and -1 Pending", replicas)
	}

	// A streaming replica keeps its state and counts in status.replicas;
	// scaling down drops the entries beyond the new count.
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

	// Scaled to 0: everything replica-side goes.
	instance.Spec.Replicas = 0
	if err := r.Update(ctx, instance); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := r.reconcileReplicas(ctx, instance, &appsv1.StatefulSet{}); err != nil {
			t.Fatal(err)
		}
	}
	for name, obj := range map[string]client.Object{
		testReplicaSTS:     &appsv1.StatefulSet{},
		testReplicaAliases: &corev1.ConfigMap{},
		"test-ro":          &corev1.Service{},
	} {
		if err := r.Get(ctx, key(name), obj); !apierrors.IsNotFound(err) {
			t.Errorf("%T %s still there after scaling to 0 (err %v)", obj, name, err)
		}
	}
	if err := r.Get(ctx, key(testReplicaSTS), &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Errorf("headless Service still there after scaling to 0 (err %v)", err)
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
