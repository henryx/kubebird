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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	testUserName       = "exampleUser"
	testReportUserName = "Report_Reader"
	testUserSecretRef  = "my-secret"
	testOwnedDatabase  = "a.fdb"
	testUsersInstance  = "test"
	testSysdbaSecret   = "test-user-sysdba"
)

func usersTestInstance(auth kubebirdv1.AuthenticationSpec) *kubebirdv1.Instance {
	return &kubebirdv1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: testUsersInstance, Namespace: resourceNamespace},
		Spec:       kubebirdv1.InstanceSpec{Image: testImage, Version: testVersion, Authentication: auth},
	}
}

func usersTestSecret(name, password string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace},
		Data:       map[string][]byte{sysdbaSecretPasswordKey: []byte(password)},
	}
}

func TestUserSecretName(t *testing.T) {
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{
		testReportUserName: {},
		"custom":           {SecretRef: testUserSecretRef},
	})
	cases := map[string]string{
		kubebirdv1.SysdbaUserName: testSysdbaSecret, // no sysdba key at all: the default
		testReportUserName:        "test-user-report-reader",
		"custom":                  testUserSecretRef,
	}
	for user, want := range cases {
		if got := userSecretName(instance, user); got != want {
			t.Errorf("userSecretName(%q) = %q, want %q", user, got, want)
		}
	}

	if got, want := userSecretNames(instance), []string{testSysdbaSecret, "test-user-report-reader", testUserSecretRef}; !slices.Equal(got, want) {
		t.Errorf("userSecretNames() = %v, want %v", got, want)
	}
}

func TestRegularUsers(t *testing.T) {
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{
		kubebirdv1.SysdbaUserName: {SecretRef: "s"},
		"zeta":                    {},
		"alpha":                   {},
	})
	if got, want := regularUsers(instance), []string{"alpha", "zeta"}; !slices.Equal(got, want) {
		t.Errorf("regularUsers() = %v, want %v", got, want)
	}
	if got := regularUsers(usersTestInstance(nil)); len(got) != 0 {
		t.Errorf("regularUsers() with no authentication = %v, want none", got)
	}
}

func TestDisplayedUserExists(t *testing.T) {
	// Actual fbsvcmgr -action_display_user output of the 3.0.14, 4.0.3 and
	// 5.0.4 images for an existing user; a missing one prints nothing.
	const out = "Login                        Full name                                 uid  gid adm\n" +
		"EXAMPLEUSER                                                              0    0  no\n"
	if !displayedUserExists(out, testUserName) {
		t.Errorf("displayedUserExists(%q, exampleUser) = false, want true", out)
	}
	if displayedUserExists(out, "example") {
		t.Errorf("displayedUserExists(%q, example) = true, want false: only whole names match", out)
	}
	if displayedUserExists("", testUserName) {
		t.Error("displayedUserExists on empty output = true, want false")
	}
}

func TestDatabaseOwnerCredentials(t *testing.T) {
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}})
	r := &InstanceReconciler{Client: versionTestClient(t, usersTestSecret("test-user-exampleuser", "user-pw"))}
	ctx := context.Background()

	for _, owner := range []string{"", kubebirdv1.SysdbaUserName, sysdbaUsername} {
		user, password, err := r.databaseOwnerCredentials(ctx, instance, kubebirdv1.DatabaseSpec{Name: testOwnedDatabase, Owner: owner}, "sysdba-pw")
		if err != nil || user != sysdbaUsername || password != "sysdba-pw" {
			t.Errorf("owner %q: got (%q, %q, %v), want (%q, sysdba-pw, nil)", owner, user, password, err, sysdbaUsername)
		}
	}

	user, password, err := r.databaseOwnerCredentials(ctx, instance, kubebirdv1.DatabaseSpec{Name: testOwnedDatabase, Owner: testUserName}, "sysdba-pw")
	if err != nil || user != testUserName || password != "user-pw" {
		t.Errorf("owner exampleUser: got (%q, %q, %v), want (exampleUser, user-pw, nil)", user, password, err)
	}

	if _, _, err := r.databaseOwnerCredentials(ctx, instance, kubebirdv1.DatabaseSpec{Name: testOwnedDatabase, Owner: "nobody"}, "sysdba-pw"); err == nil {
		t.Error("owner not in spec.authentication: want an error")
	}
}

// TestReconcileUsersUpToDate checks that users whose Secrets haven't
// changed since their passwords were applied aren't touched: no exec into
// the pod (the reconciler has no ClientSet, so one would panic) and no
// status write.
func TestReconcileUsersUpToDate(t *testing.T) {
	ctx := context.Background()
	c := versionTestClient(t, usersTestSecret("test-user-exampleuser", "user-pw"))
	secret := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Name: "test-user-exampleuser", Namespace: resourceNamespace}, secret); err != nil {
		t.Fatal(err)
	}

	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}})
	instance.Status.Users = []kubebirdv1.UserStatus{{Name: testUserName, SecretVersion: secret.ResourceVersion}}
	r := &InstanceReconciler{Client: c}
	if err := r.reconcileUsers(ctx, instance); err != nil {
		t.Fatalf("reconcileUsers() failed: %v", err)
	}

	if err := r.reconcileUsers(ctx, usersTestInstance(nil)); err != nil {
		t.Fatalf("reconcileUsers() with no users at all failed: %v", err)
	}
}

// TestReconcileSysdbaSecretFromLegacy checks that an Instance created by
// Kubebird 0.4.0 or earlier, whose generated SYSDBA Secret is still named
// "<instance>-sysdba", gets its new "<instance>-user-sysdba" Secret with
// the same password instead of a generated one, leaving the legacy Secret
// alone, while a regular user's Secret is never copied from it.
func TestReconcileSysdbaSecretFromLegacy(t *testing.T) {
	ctx := context.Background()
	c := versionTestClient(t, usersTestSecret("test-sysdba", "legacy-pw"))
	r := &InstanceReconciler{Client: c}
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}})

	if err := r.reconcileSysdbaSecret(ctx, instance); err != nil {
		t.Fatalf("reconcileSysdbaSecret() failed: %v", err)
	}
	if err := r.reconcileRegularUserSecrets(ctx, instance); err != nil {
		t.Fatalf("reconcileRegularUserSecrets() failed: %v", err)
	}

	secret := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Name: testSysdbaSecret, Namespace: resourceNamespace}, secret); err != nil {
		t.Fatalf("new SYSDBA Secret not created: %v", err)
	}
	if got := string(secret.Data[sysdbaSecretPasswordKey]); got != "legacy-pw" {
		t.Errorf("new SYSDBA Secret password = %q, want the legacy one", got)
	}
	if got := string(secret.Data[sysdbaSecretUsernameKey]); got != sysdbaUsername {
		t.Errorf("new SYSDBA Secret username = %q, want %q", got, sysdbaUsername)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "test-sysdba", Namespace: resourceNamespace}, &corev1.Secret{}); err != nil {
		t.Errorf("legacy SYSDBA Secret must be left alone: %v", err)
	}

	user := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Name: "test-user-exampleuser", Namespace: resourceNamespace}, user); err != nil {
		t.Fatalf("regular user Secret not created: %v", err)
	}
	if got := user.StringData[sysdbaSecretPasswordKey] + string(user.Data[sysdbaSecretPasswordKey]); got == "" || got == "legacy-pw" {
		t.Errorf("regular user Secret password = %q, want a generated one", got)
	}
}

// TestReconcileUsersAppliesAndDeletes checks that reconcileUsers, through
// fbsvcmgr, creates a user missing from the security database, gives an
// existing one its Secret's password, deletes one no longer in
// spec.authentication unless only its key's letter case changed, skips
// deleting one already gone, never puts a password in an exec's command,
// and records the users with their Secrets' versions.
func TestReconcileUsersAppliesAndDeletes(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	pod.write(t, pod.usersFile(), "EXAMPLEUSER\nGONE\n")
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}, testReportUserName: {}})
	instance.Status.Users = []kubebirdv1.UserStatus{
		{Name: "exampleuser", SecretVersion: "0"}, // the same user, under its old key
		{Name: "gone", SecretVersion: "0"},
		{Name: "vanished", SecretVersion: "0"}, // already deleted by other means
	}
	r := fakePodReconciler(t, pod, instance,
		usersTestSecret(provisionUserSecret, provisionUserPassword),
		usersTestSecret("test-user-report-reader", "report-pw"))

	if err := r.reconcileUsers(ctx, instance); err != nil {
		t.Fatalf("reconcileUsers() failed: %v", err)
	}

	var actions []string
	for _, call := range pod.stubCalls(t, binFbsvcmgr) {
		if fields := strings.Fields(call); !strings.Contains(call, actionDisplayUser) {
			actions = append(actions, strings.Join(fields[6:], " "))
		}
	}
	want := []string{
		actionAddUser + " " + flagSecUsername + " " + testReportUserName + " " + flagSecPassword + " report-pw",
		actionModifyUser + " " + flagSecUsername + " " + testUserName + " " + flagSecPassword + " " + provisionUserPassword,
		actionDeleteUser + " " + flagSecUsername + " gone",
	}
	if !slices.Equal(actions, want) {
		t.Errorf("fbsvcmgr actions = %q, want %q", actions, want)
	}
	if !strings.HasPrefix(pod.stubCalls(t, binFbsvcmgr)[0], "fbsvcmgr "+serviceManagerConn+" -user SYSDBA -password "+
		provisionSysdbaPassword+" ") {
		t.Errorf("fbsvcmgr didn't run as SYSDBA: %q", pod.stubCalls(t, binFbsvcmgr)[0])
	}
	pod.expectNoSecretInCommands(t, provisionSysdbaPassword, provisionUserPassword, "report-pw")

	reread(t, r, instance)
	names := make([]string, 0, len(instance.Status.Users))
	for _, u := range instance.Status.Users {
		if u.SecretVersion == "" || u.SecretVersion == "0" {
			t.Errorf("user %s recorded with Secret version %q", u.Name, u.SecretVersion)
		}
		names = append(names, u.Name)
	}
	if want := []string{testReportUserName, testUserName}; !slices.Equal(names, want) {
		t.Errorf("status.users = %v, want %v", names, want)
	}
}

// TestReconcileUsersFailure checks that a failed lookup is returned and
// leaves status.users alone, so the next reconcile tries again.
func TestReconcileUsersFailure(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	pod.failing(t, binFbsvcmgr)
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}})
	r := fakePodReconciler(t, pod, instance, usersTestSecret(provisionUserSecret, provisionUserPassword))

	err := r.reconcileUsers(ctx, instance)
	if err == nil || !strings.Contains(err.Error(), "failed to look up Firebird user "+testUserName) {
		t.Fatalf("reconcileUsers() = %v, want the lookup failure", err)
	}
	reread(t, r, instance)
	if len(instance.Status.Users) != 0 {
		t.Errorf("status.users = %v after a failure, want none", instance.Status.Users)
	}
}

// TestFindInstancesForSecret checks that a Secret maps to the Instances of
// its namespace referencing it, as a user's or as the s3 destination's
// credentials, and to none when the Instances can't be listed.
func TestFindInstancesForSecret(t *testing.T) {
	ctx := context.Background()
	const shared = "shared"
	withUser := func(name, namespace, secretRef string) *kubebirdv1.Instance {
		instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {SecretRef: secretRef}})
		instance.Name, instance.Namespace = name, namespace
		return instance
	}
	s3 := s3TestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: shared}})
	s3.Name, s3.Namespace = "s3", resourceNamespace
	objs := []client.Object{withUser("a", resourceNamespace, ""), withUser("b", resourceNamespace, shared), s3,
		withUser("elsewhere", "other", shared)}

	scheme := versionTestClient(t).Scheme()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithIndex(&kubebirdv1.Instance{}, secretRefIndexField, instanceSecretRefs).Build()
	r := &InstanceReconciler{Client: c}
	secretIn := func(name string) *corev1.Secret {
		return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resourceNamespace}}
	}
	names := func(requests []reconcile.Request) []string {
		out := make([]string, 0, len(requests))
		for _, req := range requests {
			if req.Namespace != resourceNamespace {
				t.Errorf("request %v from another namespace", req)
			}
			out = append(out, req.Name)
		}
		slices.Sort(out)
		return out
	}

	cases := map[string][]string{
		shared:               {"b", "s3"},
		"a-user-exampleuser": {"a"},
		"a-user-sysdba":      {"a"},
		"not-referenced":     nil,
	}
	for secret, want := range cases {
		if got := names(r.findInstancesForSecret(ctx, secretIn(secret))); !slices.Equal(got, want) {
			t.Errorf("Secret %s: got %v, want %v", secret, got, want)
		}
	}

	unindexed := &InstanceReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()}
	if got := unindexed.findInstancesForSecret(ctx, secretIn(shared)); got != nil {
		t.Errorf("without the index: got %v, want none", got)
	}
}
