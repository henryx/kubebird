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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	// legacyTestPod is the legacy "test" StatefulSet's pod, the primary
	// a move onto member names starts from.
	legacyTestPod = "test-0"
	// promotedTestPod is the first replica member's pod, promoted.
	promotedTestPod  = "test-0-0"
	legacyTestSeedID = "seed-legacy"
	// foreignTestInstance is another Instance's name.
	foreignTestInstance = "other"
)

// TestPromoteDatabasesScript checks the promoted member's init step: every
// listed database taken out of replica mode, a missing one skipped, then
// the seeded marker and the list removed; nothing without a list; a name
// with a path refused; and a failing gfix stopping it with the list kept,
// so the next start runs it again.
func TestPromoteDatabasesScript(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, seedTestDataDir)
	list := filepath.Join(data, promoteListName)
	marker := filepath.Join(data, replicaSeededMarkerName)
	run := func(env ...string) (string, error) {
		output, err := seedScriptCommand(t, dir, promoteDatabasesScript(), env...).CombinedOutput()
		return string(output), err
	}

	// No list: nothing runs.
	if output, err := run(); err != nil || exists(filepath.Join(dir, "gfix.log")) {
		t.Fatalf("without a list = %v, gfix run %v: %s", err, exists(filepath.Join(dir, "gfix.log")), output)
	}

	writeFile(t, filepath.Join(data, testSecurityDatabase4), "security")
	writeFile(t, filepath.Join(data, seedTestDatabase), "a")
	writeFile(t, marker, legacyTestSeedID)
	writeFile(t, list, testSecurityDatabase4+"\n"+seedTestDatabase+"\nmissing.fdb\n")

	// gfix fails: stopped, the list kept.
	if output, err := run("STUB_FAIL_READ_ONLY=1"); err == nil || !exists(list) || !exists(marker) {
		t.Fatalf("with gfix failing = %v, list kept %v, marker kept %v: %s", err, exists(list), exists(marker), output)
	}
	if err := os.Remove(filepath.Join(dir, "gfix.log")); err != nil {
		t.Fatal(err)
	}

	output, err := run()
	if err != nil {
		t.Fatalf("promotion failed: %v: %s", err, output)
	}
	var want string
	for _, name := range []string{testSecurityDatabase4, seedTestDatabase} {
		want += "-user SYSDBA -replica none " + filepath.Join(data, name) + "\n"
	}
	if got := readFile(t, filepath.Join(dir, "gfix.log")); got != want {
		t.Errorf("gfix calls:\n%s\nwant\n%s", got, want)
	}
	if !strings.Contains(output, "Skipping missing.fdb") {
		t.Errorf("a missing database wasn't reported skipped: %s", output)
	}
	if exists(list) || exists(marker) {
		t.Errorf("list kept %v, seeded marker kept %v; want both removed", exists(list), exists(marker))
	}

	writeFile(t, list, "../a.fdb\n")
	if output, err := run(); err == nil || !strings.Contains(output, "Refusing to promote") {
		t.Errorf("a name with a path = %v: %s; want it refused", err, output)
	}
}

// TestSecurityDatabaseInitContainerPromotes checks a member's
// security-database-init runs promoteDatabasesScript first, before the
// security database is published, while a legacy instance's "<name>"
// StatefulSet never gets it.
func TestSecurityDatabaseInitContainerPromotes(t *testing.T) {
	instance := replicationTestInstance(1)
	script := securityDatabaseInitContainer(instance, "img").Command[2]
	if !strings.HasPrefix(script, promoteDatabasesScript()) {
		t.Errorf("a member's security-database-init doesn't start with the promotion:\n%s", script)
	}
	if !strings.Contains(script, securityDatabasePublishScript(instance)) {
		t.Errorf("the security database isn't published after the promotion:\n%s", script)
	}
	shadowMounted := func() bool {
		return slices.ContainsFunc(securityDatabaseInitContainer(instance, "img").VolumeMounts, func(m corev1.VolumeMount) bool {
			return m.Name == shadowVolumeName && m.MountPath == shadowDataMountPath
		})
	}
	if shadowMounted() {
		t.Error("the shadow volume is mounted without spec.storage.shadow")
	}
	// gfix -replica none drops a shadow whose file it can't see.
	instance.Spec.Storage.Shadow = &kubebirdv1.StorageVolumeSpec{}
	if !shadowMounted() {
		t.Error("the promotion runs without the shadow volume mounted")
	}

	instance.Status.Names = kubebirdv1.InstanceNamesLegacy
	instance.Status.PrimaryMember = instance.Name
	if script := securityDatabaseInitContainer(instance, "img").Command[2]; strings.Contains(script, promoteListName) {
		t.Errorf("the legacy primary's security-database-init promotes:\n%s", script)
	}
	if shadowMounted() {
		t.Error("the legacy primary's security-database-init mounts the shadow volume")
	}
}

// TestMutateStatefulSetRollsPromotedMember checks the primary's StatefulSet
// rolls its pod on a template change, a replica member promoted to it
// included (OnDelete before).
func TestMutateStatefulSetRollsPromotedMember(t *testing.T) {
	instance := replicationTestInstance(0)
	r := replicationTestReconciler(t, instance)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
	sts.Spec.UpdateStrategy.Type = appsv1.OnDeleteStatefulSetStrategyType
	if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
		t.Fatal(err)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		t.Errorf("update strategy = %q, want RollingUpdate", sts.Spec.UpdateStrategy.Type)
	}
}

// legacyMigrationInstance returns an Instance with 0.5.0's names and two
// replicas, its first replica member's seed copied and recorded.
func legacyMigrationInstance() *kubebirdv1.Instance {
	instance := seedTestInstance([]string{seedTestDatabase},
		kubebirdv1.ReplicaStatus{Name: promotedTestPod, State: kubebirdv1.ReplicaStateSeeding})
	instance.Spec.Replicas = 2
	instance.Status.Names = kubebirdv1.InstanceNamesLegacy
	instance.Status.PrimaryMember = instance.Name
	instance.Status.Replication.SeedID = legacyTestSeedID
	instance.Status.Replication.Seed = &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{
		{Name: promotedTestPod, Databases: []string{testSecurityDatabase4, seedTestDatabase}}}}
	return instance
}

// TestLegacyPromotionFlow drives a legacy Instance's move onto member
// names: one replica member asked for; its seed ending with the old
// primary still held and a promotion recorded; the old primary's
// StatefulSet deleted, waiting for its pod; the databases listed on the
// promoted member; the role moved, its replica entry and the seed ID
// dropped; and the other replicas then new members.
func TestLegacyPromotionFlow(t *testing.T) {
	ctx := context.Background()
	instance := legacyMigrationInstance()
	if got := replicaMembers(instance); !slices.Equal(got, []string{testPrimaryMember}) {
		t.Fatalf("replica members while legacy = %v, want only %s", got, testPrimaryMember)
	}

	env := newSeedTestEnv(t, instance, []string{legacyTestPod})
	r := env.r
	member := env.roots[seedTestPrimaryPod] // the promoted member's volume
	legacy := env.roots[legacyTestPod]
	env.setPod(t, seedTestPod(legacyTestPod, seedPodHeld, false, legacyTestSeedID))
	promoted := seedTestPod(promotedTestPod, seedPodServing, true, "")
	promoted.Status.Phase = corev1.PodRunning
	env.setPod(t, promoted)
	writeFile(t, filepath.Join(member, replicaSeededMarkerName), legacyTestSeedID)

	// The seed ends: the primary stays held, a promotion is recorded.
	wantWaiting(t, r.driveReplicaSeed(ctx, instance), "ending the seed")
	if exists(filepath.Join(legacy, replicaSeedDoneMarkerPrefix+legacyTestSeedID)) {
		t.Fatal("the legacy primary was released")
	}
	status := instance.Status.Replication
	want := kubebirdv1.Promotion{Member: testPrimaryMember, From: instance.Name, Stage: kubebirdv1.PromotionStageFencing,
		Databases: []string{testSecurityDatabase4, seedTestDatabase}}
	if status.Seed != nil || status.Promotion == nil || status.Promotion.Member != want.Member ||
		status.Promotion.From != want.From || status.Promotion.Stage != want.Stage ||
		!slices.Equal(status.Promotion.Databases, want.Databases) {
		t.Fatalf("after the seed: seed %+v, promotion %+v; want %+v", status.Seed, status.Promotion, want)
	}

	// Fencing: the legacy StatefulSet goes, then its pod.
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace}}
	if err := controllerutil.SetControllerReference(instance, sts, r.Scheme); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, sts); err != nil {
		t.Fatal(err)
	}
	handled, err := r.reconcilePromotion(ctx, instance)
	wantWaiting(t, err, "waiting for the old primary's pod")
	if !handled || status.Promotion.Stage != kubebirdv1.PromotionStageFencing {
		t.Fatalf("handled %v, stage %s; want Fencing while the old pod runs", handled, status.Promotion.Stage)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the legacy StatefulSet wasn't deleted (err %v)", err)
	}
	if err := r.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: legacyTestPod, Namespace: instance.Namespace}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.reconcilePromotion(ctx, instance); status.Promotion.Stage != kubebirdv1.PromotionStagePromoting {
		t.Fatalf("stage %s (err %v); want Promoting once the old pod is gone", status.Promotion.Stage, err)
	}
	if exists(filepath.Join(member, promoteListName)) {
		t.Fatal("the databases were listed before the Promoting stage")
	}

	// Promoting: the list written, the role moved.
	if _, err := r.reconcilePromotion(ctx, instance); err == nil {
		t.Fatal("moving the role returned no waitingError")
	}
	if got := readFile(t, filepath.Join(member, promoteListName)); got != testSecurityDatabase4+"\n"+seedTestDatabase+"\n" {
		t.Errorf("promote list = %q", got)
	}
	status = instance.Status.Replication
	if instance.Status.Names != kubebirdv1.InstanceNamesMembers || instance.Status.PrimaryMember != testPrimaryMember ||
		status.Promotion != nil || status.SeedID != "" || len(status.Replicas) != 0 {
		t.Fatalf("after promoting: names %s, primary %s, promotion %+v, seedID %q, replicas %+v",
			instance.Status.Names, instance.Status.PrimaryMember, status.Promotion, status.SeedID, status.Replicas)
	}
	stored := &kubebirdv1.Instance{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(instance), stored); err != nil {
		t.Fatal(err)
	}
	replication := stored.Status.Replication
	if got, want := fmt.Sprint(stored.Status.PrimaryMember, replication.Promotion == nil, replication.Epoch),
		fmt.Sprint(testPrimaryMember, true, int64(1)); got != want {
		t.Errorf("stored primary, promotion cleared, epoch = %s, want %s", got, want)
	}
	if handled, err := r.reconcilePromotion(ctx, instance); handled || err != nil {
		t.Errorf("after the promotion: handled %v, err %v; want the reconcile back", handled, err)
	}
	if got := replicaMembers(instance); !slices.Equal(got, []string{testReplicaMember, testReplicaMember2}) {
		t.Errorf("replica members after the move = %v, want %s and %s", got, testReplicaMember, testReplicaMember2)
	}
}

// TestLegacyPromotionWaits checks the Promoting stage waits for the
// promoted member's server, and the Fencing stage refuses a StatefulSet
// the Instance doesn't control.
func TestLegacyPromotionWaits(t *testing.T) {
	ctx := context.Background()
	instance := legacyMigrationInstance()
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Promotion = &kubebirdv1.Promotion{Member: testPrimaryMember, From: instance.Name,
		Stage: kubebirdv1.PromotionStagePromoting, Databases: []string{seedTestDatabase}}
	env := newSeedTestEnv(t, instance, nil)
	env.setPod(t, seedTestPod(promotedTestPod, seedPodHeld, false, ""))
	_, err := env.r.reconcilePromotion(ctx, instance)
	wantWaiting(t, err, "the promoted member held")
	if instance.Status.PrimaryMember != instance.Name || exists(filepath.Join(env.roots[seedTestPrimaryPod], promoteListName)) {
		t.Fatal("the role moved to a member whose server isn't running")
	}

	instance.Status.Replication.Promotion.Stage = kubebirdv1.PromotionStageFencing
	foreign := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace}}
	if err := env.r.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	_, err = env.r.reconcilePromotion(ctx, instance)
	if _, waiting := errors.AsType[*waitingError](err); err == nil || waiting {
		t.Fatalf("fencing an uncontrolled StatefulSet = %v, want an error", err)
	}
	if err := env.r.Get(ctx, client.ObjectKeyFromObject(foreign), &appsv1.StatefulSet{}); err != nil {
		t.Errorf("an uncontrolled StatefulSet was deleted (err %v)", err)
	}
}

// TestReleaseLegacyStorage checks "<name>-primary" and "<name>-shadow" are
// deleted once the Instance has member names and its primary is ready
// (or it's being deleted), and never while legacy, before the primary is
// ready, or when another Instance labelled them.
func TestReleaseLegacyStorage(t *testing.T) {
	ctx := context.Background()
	legacyPVCs := func(owner string) []client.Object {
		objs := make([]client.Object, 0, 2)
		for _, name := range []string{testScheduleInstanceName + "-" + primaryVolumeName, testScheduleInstanceName + "-" + shadowVolumeName} {
			objs = append(objs, &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name,
				Namespace: resourceNamespace, Labels: map[string]string{instanceLabelKey: owner}}})
		}
		return objs
	}
	for _, c := range []struct {
		name    string
		names   kubebirdv1.InstanceNames
		ready   bool
		owner   string
		deleted bool
	}{
		{"moved, primary ready", kubebirdv1.InstanceNamesMembers, true, testScheduleInstanceName, true},
		{"moved, primary not ready", kubebirdv1.InstanceNamesMembers, false, testScheduleInstanceName, false},
		{"still legacy", kubebirdv1.InstanceNamesLegacy, true, testScheduleInstanceName, false},
		{"another Instance's", kubebirdv1.InstanceNamesMembers, true, foreignTestInstance, false},
	} {
		instance := replicationTestInstance(1)
		instance.Status.Names = c.names
		pvcs := legacyPVCs(c.owner)
		r := replicationTestReconciler(t, instance, pvcs...)
		if err := r.releaseLegacyStorage(ctx, instance, c.ready); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		for _, pvc := range pvcs {
			err := r.Get(ctx, client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{})
			if gone := apierrors.IsNotFound(err); gone != c.deleted {
				t.Errorf("%s: %s deleted %v, want %v", c.name, pvc.GetName(), gone, c.deleted)
			}
		}
	}
}

// TestDeletionReleasesLegacyStorage checks deleting an Instance moved onto
// member names releases the legacy PVCs too, its new primary never ready.
func TestDeletionReleasesLegacyStorage(t *testing.T) {
	instance := replicaTestInstance(1)
	instance.Finalizers = []string{finalizerName}
	instance.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
	instance.Status.Names = kubebirdv1.InstanceNamesMembers
	instance.Status.PrimaryMember = testPrimaryMember
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: instance.Name + "-" + primaryVolumeName,
		Namespace: instance.Namespace, Labels: map[string]string{instanceLabelKey: instance.Name}}}
	r := replicationTestReconciler(t, instance, instance, pvc)
	ctx := context.Background()
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(instance)}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), &corev1.PersistentVolumeClaim{}); !apierrors.IsNotFound(err) {
		t.Errorf("the legacy primary PVC was kept on deletion (err %v)", err)
	}
}

// TestReconcileStopsAtPromotion checks a promotion in progress takes over
// the reconcile: the old primary's StatefulSet is deleted, and nothing
// else, not even the Service, is reconciled until the role has moved.
func TestReconcileStopsAtPromotion(t *testing.T) {
	ctx := context.Background()
	instance := legacyMigrationInstance()
	instance.Finalizers = []string{finalizerName}
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Promotion = &kubebirdv1.Promotion{Member: testPrimaryMember, From: instance.Name,
		Stage: kubebirdv1.PromotionStageFencing, Databases: []string{seedTestDatabase}}
	r := replicationTestReconciler(t, instance, instance)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace}}
	if err := controllerutil.SetControllerReference(instance, sts, r.Scheme); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, sts); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(instance)}); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Errorf("the old primary's StatefulSet wasn't deleted (err %v)", err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Errorf("the Service was reconciled during the promotion (err %v)", err)
	}
	stored := &kubebirdv1.Instance{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(instance), stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Replication.Promotion == nil || stored.Status.Replication.Promotion.Stage != kubebirdv1.PromotionStagePromoting ||
		!strings.Contains(stored.Status.Message, "Promoting") {
		t.Errorf("stored promotion %+v, message %q; want Promoting", stored.Status.Replication.Promotion, stored.Status.Message)
	}
}
