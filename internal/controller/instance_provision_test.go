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

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	provisionSysdbaPassword = "sysdba-pw"
	provisionUserPassword   = "user-pw"
	provisionUserSecret     = "test-user-exampleuser"
	provisionDatabaseB      = "b.fdb"
	provisionDatabaseC      = "c.fdb"
	provisionOrphanDatabase = "old.fdb"
	provisionPageSize       = 8192
	provisionCharset        = "UTF8"
)

// Stub binaries for fakePod. Each logs its name, its arguments and its
// stdin to $STUB_LOG, and fails when $STUB_FAIL names it. isql creates the
// files a CREATE DATABASE or CREATE SHADOW line of its script names, and
// DROP DATABASE removes the database it was given; gbak creates the file
// it restores into; fbsvcmgr keeps its users in $STUB_USERS, one
// uppercased name per line, printing -action_display_user's header and row
// like the real one (see displayedUserExists).
const (
	stubPrologue = `#!/bin/sh
in=$(cat)
printf '%s %s\n%s\n' "$(basename "$0")" "$*" "$in" >> "$STUB_LOG"
if [ "$(cat "$STUB_FAIL" 2>/dev/null)" = "$(basename "$0")" ]; then
	echo "$(basename "$0") failed" >&2
	exit 1
fi
for last; do :; done
`
	podIsqlStub = stubPrologue + `printf '%s\n' "$in" | sed -n "s/^CREATE DATABASE '\([^']*\)'.*/\1/p; s/^CREATE SHADOW 1 '\([^']*\)'.*/\1/p" |
while read -r f; do : > "$f"; done
case "$in" in *"DROP DATABASE;"*) rm -f "$last" ;; esac
`
	podGbakStub     = stubPrologue + `: > "$last"` + "\n"
	podFbsvcmgrStub = stubPrologue + `action=; user=; prev=
for a; do
	[ "$prev" = -sec_username ] && user=$(printf '%s' "$a" | tr '[:lower:]' '[:upper:]')
	case "$a" in -action_*) action=$a ;; esac
	prev=$a
done
case "$action" in
-action_display_user)
	if grep -qx "$user" "$STUB_USERS"; then
		echo "Login                        Full name                                 uid  gid adm"
		echo "$user                                                              0    0  no"
	fi ;;
-action_add_user) echo "$user" >> "$STUB_USERS" ;;
-action_delete_user) grep -vx "$user" "$STUB_USERS" > "$STUB_USERS.new"; mv "$STUB_USERS.new" "$STUB_USERS" ;;
esac
`
)

// fakePod is the Firebird pod of the "test" Instance, run on this machine:
// every exec into its firebird container runs its command under sh, with
// the data, shadow and backup volumes moved into temporary directories
// (in the command and its stdin) and stub isql, gbak and fbsvcmgr on PATH.
// A command's non-zero exit is returned as the CodeExitError the API
// server's exec returns.
type fakePod struct {
	data, shadow, backup string
	bin                  string

	mu       sync.Mutex
	commands []string
}

func newFakePod(t *testing.T) *fakePod {
	t.Helper()
	root := t.TempDir()
	p := &fakePod{
		data:   filepath.Join(root, "data"),
		shadow: filepath.Join(root, "shadow"),
		backup: filepath.Join(root, "backup"),
		bin:    filepath.Join(root, "bin"),
	}
	for _, dir := range []string{p.data, p.shadow, p.backup, p.bin} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	stubs := map[string]string{binIsql: podIsqlStub, binGbak: podGbakStub, binFbsvcmgr: podFbsvcmgrStub}
	for name, script := range stubs {
		if err := os.WriteFile(filepath.Join(p.bin, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	p.write(t, p.usersFile(), "")
	return p
}

// local maps a path inside the pod to where it is on this machine.
func (p *fakePod) local(s string) string {
	return strings.NewReplacer(
		primaryDataMountPath, p.data,
		shadowDataMountPath, p.shadow,
		backupDataMountPath, p.backup,
	).Replace(s)
}

func (p *fakePod) usersFile() string { return filepath.Join(p.bin, "users") }

// write creates file, a path inside the pod, holding content.
func (p *fakePod) write(t *testing.T, file, content string) {
	t.Helper()
	file = p.local(file)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// exists reports whether file, a path inside the pod, exists.
func (p *fakePod) exists(file string) bool {
	_, err := os.Stat(p.local(file))
	return err == nil
}

// failing makes the stub bin fail from now on ("" for none).
func (p *fakePod) failing(t *testing.T, bin string) {
	t.Helper()
	p.write(t, filepath.Join(p.bin, "fail"), bin)
}

// stubLog returns what the stubs logged.
func (p *fakePod) stubLog(t *testing.T) string {
	t.Helper()
	out, err := os.ReadFile(filepath.Join(p.bin, "log"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(out)
}

// stubCalls returns the stub log's command lines of bin.
func (p *fakePod) stubCalls(t *testing.T, bin string) []string {
	t.Helper()
	var calls []string
	for line := range strings.SplitSeq(p.stubLog(t), "\n") {
		if strings.HasPrefix(line, bin+" ") {
			calls = append(calls, line)
		}
	}
	return calls
}

// expectNoSecretInCommands fails if any exec's command, which lands in the
// API server's audit log, carries one of secrets.
func (p *fakePod) expectNoSecretInCommands(t *testing.T, secrets ...string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.commands {
		for _, s := range secrets {
			if strings.Contains(c, s) {
				t.Errorf("exec command %q carries a password", c)
			}
		}
	}
}

func (p *fakePod) handler() fakeExecHandler {
	return func(ctx context.Context, query url.Values, opts remotecommand.StreamOptions) error {
		command := slices.Clone(query["command"])
		p.mu.Lock()
		p.commands = append(p.commands, strings.Join(command, " "))
		p.mu.Unlock()
		for i := range command {
			command[i] = p.local(command[i])
		}
		cmd := exec.CommandContext(ctx, command[0], command[1:]...)
		if opts.Stdin != nil {
			stdin, err := io.ReadAll(opts.Stdin)
			if err != nil {
				return err
			}
			cmd.Stdin = strings.NewReader(p.local(string(stdin)))
		}
		cmd.Stdout, cmd.Stderr = opts.Stdout, opts.Stderr
		cmd.Env = append(os.Environ(),
			"PATH="+p.bin+":"+os.Getenv("PATH"),
			"STUB_LOG="+filepath.Join(p.bin, "log"),
			"STUB_FAIL="+filepath.Join(p.bin, "fail"),
			"STUB_USERS="+p.usersFile(),
		)
		err := cmd.Run()
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			return utilexec.CodeExitError{Err: err, Code: exitErr.ExitCode()}
		}
		return err
	}
}

// fakePodReconciler returns a reconciler on a fake client holding objs, the
// instance and its SYSDBA Secret, whose execs into the instance's Firebird
// pod run on pod. instance is re-read, so a status update can follow.
func fakePodReconciler(t *testing.T, pod *fakePod, instance *kubebirdv1.Instance, objs ...client.Object) *InstanceReconciler {
	t.Helper()
	r, _ := fakeExecReconciler(t, map[string]fakeExecHandler{
		firebirdPodName(instance) + "/" + containerName: pod.handler(),
	})
	sysdba := usersTestSecret(sysdbaSecretRefName(instance), provisionSysdbaPassword)
	r.Client = versionTestClient(t, append(objs, instance, sysdba)...)
	r.Scheme = r.Client.Scheme()
	reread(t, r, instance)
	return r
}

// reread replaces instance with the fake client's copy.
func reread(t *testing.T, r *InstanceReconciler, instance *kubebirdv1.Instance) {
	t.Helper()
	key := types.NamespacedName{Name: instance.Name, Namespace: instance.Namespace}
	if err := r.Get(context.Background(), key, instance); err != nil {
		t.Fatal(err)
	}
}

// readyStatefulSet is the instance's StatefulSet with its pod ready, which
// reconcileDatabases waits for.
func readyStatefulSet() *appsv1.StatefulSet {
	return &appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{ReadyReplicas: 1}}
}

// provisionTestDatabase returns a database spec with the CRD's defaults.
func provisionTestDatabase(name string) kubebirdv1.DatabaseSpec {
	return kubebirdv1.DatabaseSpec{Name: name, PageSize: provisionPageSize, Charset: provisionCharset, Collation: provisionCharset}
}

// withLocalBackup enables a local backup destination.
func withLocalBackup(instance *kubebirdv1.Instance) *kubebirdv1.Instance {
	instance.Spec.Backup = kubebirdv1.BackupSpec{
		Enabled:      true,
		Destinations: []kubebirdv1.BackupDestinationSpec{{Local: &kubebirdv1.LocalBackupSpec{}}},
	}
	return instance
}

// backupPath returns where the backup of database sits inside the pod.
func backupPath(database string) string {
	return filepath.Join(instanceBackupDir(), backupFileName(database))
}

func dataPath(database string) string { return filepath.Join(primaryDataMountPath, database) }

// TestReconcileDatabasesCreates checks that every database in
// spec.databases but not in status.databases is created by isql with its
// page size, charset and collation, as its owner, with its shadow, without
// a password in any exec's command, and recorded in status.
func TestReconcileDatabasesCreates(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(kubebirdv1.AuthenticationSpec{testUserName: {}})
	owned := provisionTestDatabase(provisionDatabaseB)
	owned.Owner, owned.Shadow = testUserName, true
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{provisionTestDatabase(testOwnedDatabase), owned}
	r := fakePodReconciler(t, pod, instance, usersTestSecret(provisionUserSecret, provisionUserPassword))

	if err := r.reconcileDatabases(ctx, instance, readyStatefulSet()); err != nil {
		t.Fatalf("reconcileDatabases() failed: %v", err)
	}

	for _, file := range []string{dataPath(testOwnedDatabase), dataPath(provisionDatabaseB),
		filepath.Join(shadowDataMountPath, provisionDatabaseB)} {
		if !pod.exists(file) {
			t.Errorf("%s wasn't created", file)
		}
	}
	if pod.exists(filepath.Join(shadowDataMountPath, testOwnedDatabase)) {
		t.Errorf("%s got a shadow without shadow: true", testOwnedDatabase)
	}
	calls := pod.stubCalls(t, binIsql)
	want := []string{
		"isql -user SYSDBA -password " + provisionSysdbaPassword,
		"isql -user " + testUserName + " -password " + provisionUserPassword,
	}
	if !slices.Equal(calls, want) {
		t.Errorf("isql calls = %q, want %q", calls, want)
	}
	if log := pod.stubLog(t); !strings.Contains(log,
		"CREATE DATABASE '"+pod.local(dataPath(testOwnedDatabase))+"' PAGE_SIZE 8192 DEFAULT CHARACTER SET UTF8 COLLATION UTF8;") {
		t.Errorf("isql didn't get a.fdb's CREATE DATABASE with its page size, charset and collation:\n%s", log)
	}
	pod.expectNoSecretInCommands(t, provisionSysdbaPassword, provisionUserPassword)

	reread(t, r, instance)
	if want := []string{testOwnedDatabase, provisionDatabaseB}; !slices.Equal(instance.Status.Databases, want) ||
		instance.Status.DatabaseCount != 2 {
		t.Errorf("status.databases = %v (count %d), want %v", instance.Status.Databases, instance.Status.DatabaseCount, want)
	}
}

// TestReconcileDatabasesRegistersExistingFile checks that a database whose
// file is already on the primary volume (created by a reconcile that failed
// before recording it) is recorded without running CREATE DATABASE again.
func TestReconcileDatabasesRegistersExistingFile(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(nil)
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{provisionTestDatabase(testOwnedDatabase)}
	r := fakePodReconciler(t, pod, instance)
	pod.write(t, dataPath(testOwnedDatabase), "existing")

	if err := r.reconcileDatabases(ctx, instance, readyStatefulSet()); err != nil {
		t.Fatalf("reconcileDatabases() failed: %v", err)
	}
	if calls := pod.stubCalls(t, binIsql); len(calls) != 0 {
		t.Errorf("isql ran on an existing database: %q", calls)
	}
	reread(t, r, instance)
	if !slices.Equal(instance.Status.Databases, []string{testOwnedDatabase}) {
		t.Errorf("status.databases = %v, want [%s]", instance.Status.Databases, testOwnedDatabase)
	}
}

// TestReconcileDatabasesDrops checks that a database recorded in
// status.databases but no longer in spec.databases is dropped and removed
// from status, leaving the others alone.
func TestReconcileDatabasesDrops(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(nil)
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{provisionTestDatabase(testOwnedDatabase)}
	instance.Status.Databases = []string{testOwnedDatabase, provisionOrphanDatabase}
	r := fakePodReconciler(t, pod, instance)
	pod.write(t, dataPath(testOwnedDatabase), "kept")
	pod.write(t, dataPath(provisionOrphanDatabase), "dropped")

	if err := r.reconcileDatabases(ctx, instance, readyStatefulSet()); err != nil {
		t.Fatalf("reconcileDatabases() failed: %v", err)
	}
	if pod.exists(dataPath(provisionOrphanDatabase)) || !pod.exists(dataPath(testOwnedDatabase)) {
		t.Errorf("after dropping %s: it exists %v, %s exists %v, want false and true", provisionOrphanDatabase,
			pod.exists(dataPath(provisionOrphanDatabase)), testOwnedDatabase, pod.exists(dataPath(testOwnedDatabase)))
	}
	want := []string{"isql -user SYSDBA -password " + provisionSysdbaPassword + " " + pod.local(dataPath(provisionOrphanDatabase))}
	if calls := pod.stubCalls(t, binIsql); !slices.Equal(calls, want) {
		t.Errorf("isql calls = %q, want %q", calls, want)
	}
	reread(t, r, instance)
	if !slices.Equal(instance.Status.Databases, []string{testOwnedDatabase}) || instance.Status.DatabaseCount != 1 {
		t.Errorf("status.databases = %v (count %d), want [%s]", instance.Status.Databases, instance.Status.DatabaseCount,
			testOwnedDatabase)
	}
}

// TestReconcileDatabasesRestoresFromBackup checks that, with a backup
// destination, a database with a backup in the backup volume is restored
// with gbak as its owner (with -kill unless it has a shadow, which isql
// then recreates), one without a backup is created, and the backup of a
// database no longer in spec.databases is reported in status.warning, the
// security database's own backup excepted.
func TestReconcileDatabasesRestoresFromBackup(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := withLocalBackup(usersTestInstance(nil))
	shadowed := provisionTestDatabase(provisionDatabaseB)
	shadowed.Shadow = true
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{
		provisionTestDatabase(testOwnedDatabase), shadowed, provisionTestDatabase(provisionDatabaseC),
	}
	r := fakePodReconciler(t, pod, instance)
	for _, db := range []string{testOwnedDatabase, provisionDatabaseB, provisionOrphanDatabase, testSecurityDatabase4} {
		pod.write(t, backupPath(db), "backup")
	}

	if err := r.reconcileDatabases(ctx, instance, readyStatefulSet()); err != nil {
		t.Fatalf("reconcileDatabases() failed: %v", err)
	}

	credentials := " -user SYSDBA -password " + provisionSysdbaPassword + " "
	want := []string{
		"gbak -create -verify -kill" + credentials + pod.local(backupPath(testOwnedDatabase)) + " " +
			pod.local(dataPath(testOwnedDatabase)),
		"gbak -create -verify" + credentials + pod.local(backupPath(provisionDatabaseB)) + " " +
			pod.local(dataPath(provisionDatabaseB)),
	}
	if calls := pod.stubCalls(t, binGbak); !slices.Equal(calls, want) {
		t.Errorf("gbak calls = %q, want %q", calls, want)
	}
	log := pod.stubLog(t)
	if !strings.Contains(log, "EXECUTE STATEMENT 'CREATE SHADOW 1 ''"+pod.local(shadowDataMountPath)+"/"+provisionDatabaseB) {
		t.Errorf("the restored %s's shadow wasn't recreated:\n%s", provisionDatabaseB, log)
	}
	if !strings.Contains(log, "CREATE DATABASE '"+pod.local(dataPath(provisionDatabaseC))+"'") ||
		strings.Contains(log, "CREATE DATABASE '"+pod.local(dataPath(testOwnedDatabase))+"'") {
		t.Errorf("want only %s, which has no backup, created:\n%s", provisionDatabaseC, log)
	}
	pod.expectNoSecretInCommands(t, provisionSysdbaPassword)

	reread(t, r, instance)
	if !strings.Contains(instance.Status.Warning, provisionOrphanDatabase) ||
		strings.Contains(instance.Status.Warning, testSecurityDatabase4) {
		t.Errorf("status.warning = %q, want only %s reported", instance.Status.Warning, provisionOrphanDatabase)
	}
	if len(instance.Status.Databases) != 3 {
		t.Errorf("status.databases = %v, want all three", instance.Status.Databases)
	}
}

// TestReconcileDatabasesFailure checks that a failed CREATE DATABASE is
// returned and leaves status.databases alone, so the next reconcile tries
// again.
func TestReconcileDatabasesFailure(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(nil)
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{provisionTestDatabase(testOwnedDatabase)}
	r := fakePodReconciler(t, pod, instance)
	pod.failing(t, binIsql)

	err := r.reconcileDatabases(ctx, instance, readyStatefulSet())
	if err == nil || !strings.Contains(err.Error(), `failed to create database "a.fdb"`) ||
		!strings.Contains(err.Error(), "isql failed") {
		t.Fatalf("reconcileDatabases() = %v, want the CREATE DATABASE failure with isql's stderr", err)
	}
	reread(t, r, instance)
	if len(instance.Status.Databases) != 0 {
		t.Errorf("status.databases = %v after a failed CREATE DATABASE, want none", instance.Status.Databases)
	}
}

// TestDatabaseFileExists checks that a file's absence (test -f exiting
// non-zero) is told apart from a failed exec.
func TestDatabaseFileExists(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(nil)
	r := fakePodReconciler(t, pod, instance)
	pod.write(t, dataPath(testOwnedDatabase), "")
	podName := firebirdPodName(instance)

	if exists, err := r.databaseFileExists(ctx, resourceNamespace, podName, dataPath(testOwnedDatabase)); !exists || err != nil {
		t.Errorf("existing file: got (%v, %v), want (true, nil)", exists, err)
	}
	if exists, err := r.databaseFileExists(ctx, resourceNamespace, podName, dataPath(provisionDatabaseB)); exists || err != nil {
		t.Errorf("missing file: got (%v, %v), want (false, nil)", exists, err)
	}
	if exists, err := r.databaseFileExists(ctx, resourceNamespace, "other-0", dataPath(testOwnedDatabase)); exists || err == nil {
		t.Errorf("failed exec: got (%v, %v), want (false, an error)", exists, err)
	}
}

// TestOrphanedBackups checks that only .fbk files without a spec.databases
// entry are reported, never the security database's, and that a backup
// directory not created yet holds none.
func TestOrphanedBackups(t *testing.T) {
	ctx := context.Background()
	pod := newFakePod(t)
	instance := usersTestInstance(nil)
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{provisionTestDatabase(testOwnedDatabase)}
	r := fakePodReconciler(t, pod, instance)
	podName := firebirdPodName(instance)

	orphaned, err := r.orphanedBackups(ctx, instance, podName)
	if err != nil || len(orphaned) != 0 {
		t.Fatalf("no backup directory: got (%v, %v), want none", orphaned, err)
	}

	for _, db := range []string{provisionOrphanDatabase, testOwnedDatabase, provisionDatabaseC, "security3.fdb", testSecurityDatabase4} {
		pod.write(t, backupPath(db), "")
	}
	pod.write(t, filepath.Join(instanceBackupDir(), "notes.txt"), "")
	orphaned, err = r.orphanedBackups(ctx, instance, podName)
	if want := []string{provisionDatabaseC, provisionOrphanDatabase}; err != nil || !slices.Equal(orphaned, want) {
		t.Errorf("got (%v, %v), want %v", orphaned, err, want)
	}
}
