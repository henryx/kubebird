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
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
	"github.com/henryx/kubebird/internal/fence"
)

const (
	testPrimaryLease    = "test-primary"
	testServiceAccount  = "test-firebird"
	testOtherLeaseOwner = "test-1"
	testFailsafeSecret  = "test-fence"
)

// testSecurityInitScript returns sts's security-database-init script.
func testSecurityInitScript(t *testing.T, sts *appsv1.StatefulSet) string {
	t.Helper()
	for _, c := range sts.Spec.Template.Spec.InitContainers {
		if c.Name == securityDatabaseInitContainerName {
			return c.Command[2]
		}
	}
	t.Fatalf("no %s in %v", securityDatabaseInitContainerName, containerNames(sts.Spec.Template.Spec.InitContainers))
	return ""
}

// TestFencedPodTemplate checks the primary's pod with failover: the
// sidecar first, whatever else the pod carries, alone with the token, the
// server under the wrapper with a liveness probe that knows about it.
func TestFencedPodTemplate(t *testing.T) {
	instance := replicaTestInstance(1)
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{SeedID: "seed"}
	r := replicationTestReconciler(t, instance)
	r.FenceImage = "registry.example/fence:1"
	spec := replicationTestStatefulSet(t, r, instance).Spec.Template.Spec

	sidecar := spec.InitContainers[0]
	if sidecar.Name != fenceContainerName || sidecar.Image != r.FenceImage ||
		ptr.Deref(sidecar.RestartPolicy, "") != corev1.ContainerRestartPolicyAlways {
		t.Errorf("first init container = %s (%s, restartPolicy %v), want the native sidecar",
			sidecar.Name, sidecar.Image, sidecar.RestartPolicy)
	}
	if want := []string{"-namespace=default", "-member=" + testPrimaryMember, "-lease=" + testPrimaryLease,
		"-failsafe=" + fence.FailsafeDir, "-proxy=test-%d-0.test-members.default.svc:3050"}; !slices.Equal(sidecar.Args, want) {
		t.Errorf("sidecar args = %v, want %v", sidecar.Args, want)
	}
	if len(spec.InitContainers) != 3 || spec.InitContainers[2].Name != replicaSeedContainerName {
		t.Errorf("init containers = %v, want the seed's hold kept last", containerNames(spec.InitContainers))
	}
	if spec.ServiceAccountName != testServiceAccount || ptr.Deref(spec.AutomountServiceAccountToken, true) {
		t.Errorf("service account %q, automount %v; want %s, false",
			spec.ServiceAccountName, spec.AutomountServiceAccountToken, testServiceAccount)
	}
	for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
		for _, volume := range []string{fenceTokenVolumeName, failsafeVolumeName} {
			if mounted := mountsVolume(c, volume); mounted != (c.Name == fenceContainerName) {
				t.Errorf("container %s mounts %s: %v", c.Name, volume, mounted)
			}
		}
	}
	server := spec.Containers[0]
	if !slices.Equal(server.Command, fence.WrapperCommand()) {
		t.Errorf("server command = %v, want the wrapper", server.Command)
	}
	if server.LivenessProbe.TCPSocket != nil || server.LivenessProbe.Exec == nil ||
		!slices.Equal(server.LivenessProbe.Exec.Command, fence.LivenessCommand(firebirdPort)) {
		t.Errorf("liveness probe = %+v, want the one passing while held", server.LivenessProbe.ProbeHandler)
	}
	if server.ReadinessProbe.TCPSocket == nil {
		t.Error("the readiness probe must fail while the server is held")
	}
}

func mountsVolume(c corev1.Container, volume string) bool {
	return slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == volume })
}

// TestFailsafeReplicaPodTemplate checks a replica's pod with failover: the
// sidecar first, listening, alone with the key, without any token; and
// nothing of it without failover.
func TestFailsafeReplicaPodTemplate(t *testing.T) {
	instance := replicaTestInstance(2)
	r := replicationTestReconciler(t, instance)
	r.FenceImage = "registry.example/fence:1"
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: testReplicaMember, Namespace: instance.Namespace}}
	render := func() corev1.PodSpec {
		t.Helper()
		if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
			t.Fatal(err)
		}
		return sts.Spec.Template.Spec
	}

	spec := render()
	sidecar := spec.InitContainers[0]
	if sidecar.Name != fenceContainerName || sidecar.Image != r.FenceImage ||
		ptr.Deref(sidecar.RestartPolicy, "") != corev1.ContainerRestartPolicyAlways {
		t.Errorf("first init container = %s (%s, restartPolicy %v), want the native sidecar",
			sidecar.Name, sidecar.Image, sidecar.RestartPolicy)
	}
	if want := []string{"-namespace=default", "-member=" + testReplicaMember, "-listen=:3055",
		"-failsafe=" + fence.FailsafeDir}; !slices.Equal(sidecar.Args, want) {
		t.Errorf("sidecar args = %v, want %v", sidecar.Args, want)
	}
	if len(sidecar.Env) != 1 || sidecar.Env[0].Name != podUIDEnvName || sidecar.Env[0].ValueFrom.FieldRef.FieldPath != "metadata.uid" {
		t.Errorf("sidecar env = %+v, want the pod's UID", sidecar.Env)
	}
	if ptr.Deref(spec.AutomountServiceAccountToken, true) || spec.ServiceAccountName != testServiceAccount {
		t.Errorf("service account %q, automount %v; want %s, false",
			spec.ServiceAccountName, spec.AutomountServiceAccountToken, testServiceAccount)
	}
	for _, c := range append(slices.Clone(spec.InitContainers), spec.Containers...) {
		for _, volume := range []string{fenceTokenVolumeName, failsafeVolumeName} {
			if mounted := mountsVolume(c, volume); mounted != (c.Name == fenceContainerName) {
				t.Errorf("container %s mounts %s: %v", c.Name, volume, mounted)
			}
		}
	}
	if !slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool {
		return v.Name == failsafeVolumeName && v.Secret != nil && v.Secret.SecretName == testFailsafeSecret
	}) {
		t.Errorf("volumes = %+v, want the failsafe's Secret", spec.Volumes)
	}

	instance.Spec.Replication.Failover.Enabled = ptr.To(false)
	spec = render()
	if slices.Contains(containerNames(spec.InitContainers), fenceContainerName) || spec.AutomountServiceAccountToken != nil ||
		spec.ServiceAccountName != "" || spec.DeprecatedServiceAccount != "" ||
		slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool { return v.Name == failsafeVolumeName }) {
		t.Errorf("without failover: still there: %+v", spec)
	}
}

// TestReconcileFailsafeSecret checks the Secret lists every replica, seeded
// or not, following spec.replicas, and keeps its key unless it's unusable.
func TestReconcileFailsafeSecret(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	r := replicationTestReconciler(t, instance, instance)
	reconcile := func() *corev1.Secret {
		t.Helper()
		if err := r.reconcileFencing(ctx, instance); err != nil {
			t.Fatal(err)
		}
		secret := &corev1.Secret{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: testFailsafeSecret}, secret); err != nil {
			t.Fatal(err)
		}
		return secret
	}
	first := reconcile()
	key := string(first.Data[fence.FailsafeKeyFile])
	if len(key) != 2*failsafeKeyBytes || !metav1.IsControlledBy(first, instance) {
		t.Errorf("key of %d bytes, owners %v", len(key), first.OwnerReferences)
	}
	peer := "test-1 test-1-0.test-members.default.svc:3055\n"
	if got := string(first.Data[fence.FailsafePeersFile]); got != peer {
		t.Errorf("peers = %q, want %q", got, peer)
	}

	instance.Spec.Replicas = 2
	second := reconcile()
	if got, want := string(second.Data[fence.FailsafePeersFile]), peer+"test-2 test-2-0.test-members.default.svc:3055\n"; got != want {
		t.Errorf("peers with two replicas = %q, want %q", got, want)
	}
	if string(second.Data[fence.FailsafeKeyFile]) != key {
		t.Error("the key changed with the replicas")
	}

	second.Data[fence.FailsafeKeyFile] = []byte("short")
	if err := r.Update(ctx, second); err != nil {
		t.Fatal(err)
	}
	if got := string(reconcile().Data[fence.FailsafeKeyFile]); len(got) != 2*failsafeKeyBytes || got == key {
		t.Errorf("a short key became %d bytes, want a new one", len(got))
	}
}

// TestUnfencedPodTemplate checks the primary isn't fenced without
// failover, and that turning it off leaves nothing of it behind.
func TestUnfencedPodTemplate(t *testing.T) {
	for name, mutate := range map[string]func(*kubebirdv1.Instance){
		"standalone":        func(i *kubebirdv1.Instance) { i.Spec.Replicas = 0 },
		"failover disabled": func(i *kubebirdv1.Instance) { i.Spec.Replication.Failover.Enabled = ptr.To(false) },
		"legacy": func(i *kubebirdv1.Instance) {
			i.Status.Names, i.Status.PrimaryMember = kubebirdv1.InstanceNamesLegacy, i.Name
		},
	} {
		instance := replicaTestInstance(1)
		r := replicationTestReconciler(t, instance)
		sts := replicationTestStatefulSet(t, r, instance)
		mutate(instance)
		sts.Name = primaryMemberName(instance)
		if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
			t.Fatal(err)
		}
		spec := sts.Spec.Template.Spec
		// Without failover, sync replication still goes through the proxy.
		proxied := slices.ContainsFunc(spec.InitContainers, func(c corev1.Container) bool {
			return c.Name == fenceContainerName && slices.Equal(c.Args, []string{proxyArg(instance)})
		})
		if proxied != (instance.Spec.Replicas > 0) {
			t.Errorf("%s: proxied: %v", name, proxied)
		}
		if spec.Containers[0].Command != nil ||
			spec.Containers[0].LivenessProbe.TCPSocket == nil {
			t.Errorf("%s: still fenced: %+v", name, spec)
		}
		if spec.ServiceAccountName != "" || spec.DeprecatedServiceAccount != "" || spec.AutomountServiceAccountToken != nil {
			t.Errorf("%s: service account %q/%q, automount %v; want none", name,
				spec.ServiceAccountName, spec.DeprecatedServiceAccount, spec.AutomountServiceAccountToken)
		}
	}
}

// TestReconcileFencing checks what the sidecar gets: a Role on its own
// Lease only, and the Lease held by the primary, moved with the role
// without touching the renewals, and released once it isn't needed.
func TestReconcileFencing(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(1)
	r := replicationTestReconciler(t, instance, instance)
	reconcile := func() {
		t.Helper()
		if err := r.reconcileFencing(ctx, instance); err != nil {
			t.Fatal(err)
		}
	}
	get := func(name string, obj client.Object) error {
		return r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: name}, obj)
	}
	reconcile()

	role, binding, lease := &rbacv1.Role{}, &rbacv1.RoleBinding{}, &coordinationv1.Lease{}
	if err := get(testServiceAccount, role); err != nil {
		t.Fatal(err)
	}
	if len(role.Rules) != 1 || !slices.Equal(role.Rules[0].ResourceNames, []string{testPrimaryLease, testPrimaryMember, testReplicaMember}) ||
		!slices.Equal(role.Rules[0].Resources, []string{"leases"}) || !slices.Equal(role.Rules[0].Verbs, []string{"get", "update"}) {
		t.Errorf("Role rules = %+v, want get and update on the instance's Leases only", role.Rules)
	}
	if err := get(testServiceAccount, binding); err != nil {
		t.Fatal(err)
	}
	if binding.RoleRef.Name != testServiceAccount || len(binding.Subjects) != 1 || binding.Subjects[0].Name != testServiceAccount {
		t.Errorf("RoleBinding = %+v to %+v", binding.Subjects, binding.RoleRef)
	}
	if err := get(testServiceAccount, &corev1.ServiceAccount{}); err != nil {
		t.Fatal(err)
	}
	if err := get(testPrimaryLease, lease); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(lease.Spec.HolderIdentity, "") != testPrimaryMember {
		t.Errorf("Lease holder = %v, want %s", lease.Spec.HolderIdentity, testPrimaryMember)
	}

	// Renewed by the sidecar, then the role moves.
	renewed := metav1.NowMicro()
	lease.Spec.RenewTime = &renewed
	if err := r.Update(ctx, lease); err != nil {
		t.Fatal(err)
	}
	instance.Status.PrimaryMember = testOtherLeaseOwner
	reconcile()
	if err := get(testPrimaryLease, lease); err != nil {
		t.Fatal(err)
	}
	if ptr.Deref(lease.Spec.HolderIdentity, "") != testOtherLeaseOwner || lease.Spec.RenewTime == nil {
		t.Errorf("Lease after the role moved = %+v, want it held by %s, its renewal kept", lease.Spec, testOtherLeaseOwner)
	}

	// Kept while fenced, or until the primary without the sidecar runs.
	remaining := func() int {
		n := 0
		for name, obj := range map[string]client.Object{testPrimaryLease: &coordinationv1.Lease{}, testServiceAccount: &rbacv1.Role{},
			testFailsafeSecret: &corev1.Secret{}} {
			if err := get(name, obj); err == nil {
				n++
			} else if !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
		}
		return n
	}
	for _, c := range []struct{ enabled, rolledOut, kept bool }{{true, true, true}, {false, false, true}, {false, true, false}} {
		instance.Spec.Replication.Failover.Enabled = &c.enabled
		if err := r.releaseFencing(ctx, instance, c.rolledOut); err != nil {
			t.Fatal(err)
		}
		if got := remaining(); (got == 3) != c.kept || !c.kept && got != 0 {
			t.Errorf("enabled %v, rolled out %v: %d objects left, want kept %v", c.enabled, c.rolledOut, got, c.kept)
		}
	}
	if err := get(testServiceAccount, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Errorf("ServiceAccount after the release = %v, want it gone", err)
	}
}

// TestReconcileMemberLeases checks each member has a Lease of its own,
// following spec.replicas, its renewals kept, the primary's Lease and
// another instance's left alone, and none left without fencing.
func TestReconcileMemberLeases(t *testing.T) {
	ctx := context.Background()
	instance := replicaTestInstance(2)
	foreignMember := foreignTestInstance + "-0"
	other := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: foreignMember, Namespace: instance.Namespace,
		Labels: map[string]string{instanceLabelKey: foreignTestInstance, memberLabelKey: foreignMember}}}
	r := replicationTestReconciler(t, instance, instance, other)
	leases := func() []string {
		t.Helper()
		var list coordinationv1.LeaseList
		if err := r.List(ctx, &list, client.InNamespace(instance.Namespace)); err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(list.Items))
		for _, lease := range list.Items {
			names = append(names, lease.Name)
			if lease.Labels[memberLabelKey] == lease.Name && lease.Name != other.Name && ptr.Deref(lease.Spec.HolderIdentity, "") != lease.Name {
				t.Errorf("Lease %s held by %v", lease.Name, lease.Spec.HolderIdentity)
			}
		}
		slices.Sort(names)
		return names
	}
	step := func(when string, want ...string) {
		t.Helper()
		if err := r.reconcileFencing(ctx, instance); err != nil {
			t.Fatal(err)
		}
		if err := r.releaseFencing(ctx, instance, true); err != nil {
			t.Fatal(err)
		}
		if got := leases(); !slices.Equal(got, want) {
			t.Errorf("%s: Leases = %v, want %v", when, got, want)
		}
	}
	step("two replicas", other.Name, testPrimaryMember, testReplicaMember, testReplicaMember2, testPrimaryLease)

	lease := &coordinationv1.Lease{}
	key := client.ObjectKey{Namespace: instance.Namespace, Name: testReplicaMember}
	if err := r.Get(ctx, key, lease); err != nil {
		t.Fatal(err)
	}
	renewed := metav1.NowMicro()
	lease.Spec.RenewTime = &renewed
	if err := r.Update(ctx, lease); err != nil {
		t.Fatal(err)
	}
	instance.Spec.Replicas = 1
	step("one replica", other.Name, testPrimaryMember, testReplicaMember, testPrimaryLease)
	if err := r.Get(ctx, key, lease); err != nil || lease.Spec.RenewTime == nil {
		t.Errorf("the kept Lease = %+v (%v), want its renewal kept", lease.Spec, err)
	}
	instance.Spec.Replication.Failover.Enabled = ptr.To(false)
	step("failover disabled", other.Name)
}

// TestLeaseHolderChanged checks renewals don't trigger reconciles, while a
// moved or deleted Lease does.
func TestLeaseHolderChanged(t *testing.T) {
	lease := func(holder string) *coordinationv1.Lease {
		renewed := metav1.NowMicro()
		return &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &renewed}}
	}
	p := leaseHolderChanged()
	if p.Update(event.UpdateEvent{ObjectOld: lease("a"), ObjectNew: lease("a")}) {
		t.Error("a renewal triggers a reconcile")
	}
	if !p.Update(event.UpdateEvent{ObjectOld: lease("a"), ObjectNew: lease("b")}) {
		t.Error("a moved Lease doesn't trigger a reconcile")
	}
	if !p.Delete(event.DeleteEvent{Object: lease("a")}) {
		t.Error("a deleted Lease doesn't trigger a reconcile")
	}
}
