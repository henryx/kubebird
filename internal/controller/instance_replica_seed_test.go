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
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	seedTestID       = "0f4c2a"
	seedTestSecurity = "security5.fdb"
	seedTestDatabase = "a.fdb"

	// seedTestDataDir and seedTestShadowDir are where seedScriptCommand
	// moves the data and shadow paths, under its directory.
	seedTestDataDir   = "data"
	seedTestShadowDir = "shadow"
)

// seedScriptCommand returns the command running script under sh, with the
// data and shadow paths moved into dir, a fast poll, and stub gfix and
// chown on PATH logging their arguments to dir/gfix.log and dir/chown.log,
// and both with isql's to dir/calls.log. The gfix stub fails -kill (as a
// copy whose shadow file is missing does), and also -replica when
// STUB_FAIL_READ_ONLY is set. The isql stub appends its stdin to
// dir/isql.stdin and creates the shadow file of the database it's given
// (in dir/shadow) unless one is there already, which Firebird would take
// for the shadow (confirmed against 4.0.3), failing instead when
// STUB_FAIL_ISQL is set.
func seedScriptCommand(t *testing.T, dir, script string, env ...string) *exec.Cmd {
	t.Helper()
	bin := filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	stubs := map[string]string{
		binGfix: `echo "$@" >> "$STUB_DIR/gfix.log"
echo "gfix $*" >> "$STUB_DIR/calls.log"
case "$*" in
*-kill*) exit 1 ;;
*-replica*) [ -z "$STUB_FAIL_READ_ONLY" ] || { echo "gfix: I/O error" >&2; exit 1; } ;;
esac
`,
		"chown": `echo "$@" >> "$STUB_DIR/chown.log"
`,
		binIsql: `echo "isql $*" >> "$STUB_DIR/calls.log"
cat >> "$STUB_DIR/isql.stdin"
[ -z "$STUB_FAIL_ISQL" ] || { echo "isql: failed" >&2; exit 1; }
for last; do :; done
# Like Firebird, an existing file at the shadow's path is taken for it.
[ -e "$STUB_DIR/shadow/${last##*/}" ] || : > "$STUB_DIR/shadow/${last##*/}"
`,
	}
	for name, body := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	script = strings.NewReplacer(
		primaryDataMountPath, filepath.Join(dir, seedTestDataDir),
		shadowDataMountPath, filepath.Join(dir, seedTestShadowDir),
		fmt.Sprintf("sleep %d", replicaSeedPollSeconds), "sleep 0.05",
	).Replace(script)
	for _, sub := range []string{seedTestDataDir, seedTestShadowDir} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "STUB_DIR="+dir)
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

// startWaiting starts cmd and checks it's still running a little later,
// i.e. waiting for something.
func startWaiting(t *testing.T, cmd *exec.Cmd) (*bytes.Buffer, <-chan error) {
	t.Helper()
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	select {
	case err := <-done:
		t.Fatalf("script exited instead of waiting: %v\n%s", err, out.String())
	case <-time.After(300 * time.Millisecond):
	}
	return &out, done
}

func waitExit(t *testing.T, done <-chan error, out *bytes.Buffer) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("script failed: %v\n%s", err, out.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("script still waiting\n%s", out.String())
	}
}

func writeFile(t *testing.T, name, content string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func exists(name string) bool {
	_, err := os.Stat(name)
	return err == nil
}

func TestPrimaryReplicaSeedScript(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, seedTestDataDir)
	script := primaryReplicaSeedScript(seedTestID)

	// Waits for its own marker, removing other seeds' markers first.
	cmd := seedScriptCommand(t, dir, script)
	writeFile(t, filepath.Join(data, replicaSeedDoneMarkerPrefix+"old"), "")
	writeFile(t, filepath.Join(data, seedTestDatabase), "db")
	out, done := startWaiting(t, cmd)
	if exists(filepath.Join(data, replicaSeedDoneMarkerPrefix+"old")) {
		t.Error("an older seed's done marker was kept")
	}
	if !exists(filepath.Join(data, seedTestDatabase)) {
		t.Error("a database file was removed")
	}
	writeFile(t, filepath.Join(data, replicaSeedDoneMarkerPrefix+seedTestID), "")
	waitExit(t, done, out)
	if !strings.Contains(out.String(), "Replica seed "+seedTestID+" done") {
		t.Errorf("output = %q", out.String())
	}

	// A restart after the seed finished goes straight on, keeping the
	// marker for the next one.
	output, err := seedScriptCommand(t, dir, script).CombinedOutput()
	if err != nil || !strings.Contains(string(output), "already done") {
		t.Fatalf("restart after the seed = %v: %s", err, output)
	}
	if !exists(filepath.Join(data, replicaSeedDoneMarkerPrefix+seedTestID)) {
		t.Error("the seed's own done marker was removed")
	}

	// A later seed waits again, dropping this one's marker.
	out, done = startWaiting(t, seedScriptCommand(t, dir, primaryReplicaSeedScript("next")))
	if exists(filepath.Join(data, replicaSeedDoneMarkerPrefix+seedTestID)) {
		t.Error("the previous seed's done marker was kept")
	}
	writeFile(t, filepath.Join(data, replicaSeedDoneMarkerPrefix+"next"), "")
	waitExit(t, done, out)
}

func TestReplicaSeedScript(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, seedTestDataDir)
	seed := filepath.Join(data, replicaSeedDirName)
	marker := filepath.Join(data, replicaSeededMarkerName)

	// Waits for the manifest, then installs every file it lists.
	out, done := startWaiting(t, seedScriptCommand(t, dir, replicaSeedScript(false)))
	if !exists(seed) {
		t.Fatal("the seed directory wasn't created")
	}
	writeFile(t, filepath.Join(data, seedTestSecurity), "image default")
	writeFile(t, filepath.Join(seed, seedTestSecurity), "primary security")
	writeFile(t, filepath.Join(seed, seedTestDatabase), "primary a")
	writeFile(t, filepath.Join(seed, "b.fdb.partial"), "unverified copy")
	writeFile(t, filepath.Join(seed, replicaSeedManifestName), seedTestSecurity+"\n"+seedTestDatabase+"\n\n")
	waitExit(t, done, out)

	if got := readFile(t, filepath.Join(data, seedTestSecurity)); got != "primary security" {
		t.Errorf("security database = %q, want the primary's copy", got)
	}
	if got := readFile(t, filepath.Join(data, seedTestDatabase)); got != "primary a" {
		t.Errorf("%s = %q, want the primary's copy", seedTestDatabase, got)
	}
	if exists(filepath.Join(data, "b.fdb")) {
		t.Error("a file missing from the manifest was installed")
	}
	if exists(seed) || !exists(marker) {
		t.Errorf("seed directory kept: %v, seeded marker written: %v", exists(seed), exists(marker))
	}
	var wantGfix, wantChown string
	for _, name := range []string{seedTestSecurity, seedTestDatabase} {
		p := filepath.Join(data, name)
		wantGfix += "-user SYSDBA -kill " + p + "\n-user SYSDBA -replica read_only " + p + "\n"
		wantChown += fileOwner + " " + p + "\n"
	}
	if got := readFile(t, filepath.Join(dir, "gfix.log")); got != wantGfix {
		t.Errorf("gfix calls:\n%s\nwant\n%s", got, wantGfix)
	}
	if got := readFile(t, filepath.Join(dir, "chown.log")); got != wantChown {
		t.Errorf("chown calls:\n%s\nwant\n%s", got, wantChown)
	}

	// Seeded already: straight on, nothing touched.
	if err := os.Remove(filepath.Join(dir, "gfix.log")); err != nil {
		t.Fatal(err)
	}
	output, err := seedScriptCommand(t, dir, replicaSeedScript(false)).CombinedOutput()
	if err != nil || !strings.Contains(string(output), "already seeded") || exists(filepath.Join(dir, "gfix.log")) {
		t.Fatalf("restart of a seeded replica = %v: %s", err, output)
	}
}

// TestReplicaSeedScriptShadows checks a replica gives the databases
// .shadows lists a shadow of its own: a fresh copy's stale shadow file
// removed before it's installed, then, between gfix -kill and gfix
// -replica read_only, an embedded CREATE SHADOW only when RDB$FILES has
// none (the path quoted for both CREATE SHADOW and EXECUTE STATEMENT), the
// file chowned; nothing for a database not listed; and a failed CREATE
// SHADOW stopping the script before the database becomes a replica.
func TestReplicaSeedScriptShadows(t *testing.T) {
	const quoted = "o'k.fdb"
	dir := t.TempDir()
	data := filepath.Join(dir, seedTestDataDir)
	shadow := filepath.Join(dir, seedTestShadowDir)
	seed := filepath.Join(data, replicaSeedDirName)
	if err := os.MkdirAll(seed, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(shadow, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{seedTestDatabase, quoted, "b.fdb"} {
		writeFile(t, filepath.Join(seed, name), "primary "+name)
	}
	writeFile(t, filepath.Join(shadow, seedTestDatabase), "stale shadow")
	writeFile(t, filepath.Join(seed, replicaSeedShadowsName), seedTestDatabase+"\n"+quoted)
	writeFile(t, filepath.Join(seed, replicaSeedManifestName), seedTestDatabase+"\n"+quoted+"\nb.fdb\n")

	output, err := seedScriptCommand(t, dir, replicaSeedScript(false)).CombinedOutput()
	if err != nil {
		t.Fatalf("seed script failed: %v: %s", err, output)
	}
	if got := readFile(t, filepath.Join(shadow, seedTestDatabase)); got != "" {
		t.Errorf("shadow of %s = %q, want the one created, not the stale file", seedTestDatabase, got)
	}
	var want string
	for _, name := range []string{seedTestDatabase, quoted} {
		p := filepath.Join(data, name)
		want += "gfix -user SYSDBA -kill " + p + "\nisql -q -user SYSDBA " + p + "\ngfix -user SYSDBA -replica read_only " + p + "\n"
	}
	p := filepath.Join(data, "b.fdb")
	want += "gfix -user SYSDBA -kill " + p + "\ngfix -user SYSDBA -replica read_only " + p + "\n"
	if got := readFile(t, filepath.Join(dir, "calls.log")); got != want {
		t.Errorf("calls:\n%s\nwant\n%s", got, want)
	}
	stdin := readFile(t, filepath.Join(dir, "isql.stdin"))
	for _, want := range []string{
		"SET BAIL ON;",
		"IF (NOT EXISTS(SELECT 1 FROM RDB$FILES WHERE RDB$SHADOW_NUMBER = 1)) THEN",
		"EXECUTE STATEMENT 'CREATE SHADOW 1 ''" + filepath.Join(shadow, seedTestDatabase) + "''';",
		"EXECUTE STATEMENT 'CREATE SHADOW 1 ''" + filepath.Join(shadow, "o''''k.fdb") + "''';",
	} {
		if !strings.Contains(stdin, want) {
			t.Errorf("isql's input lacks %q:\n%s", want, stdin)
		}
	}
	chowned := fileOwner + " " + filepath.Join(shadow, seedTestDatabase) + "\n"
	if got := readFile(t, filepath.Join(dir, "chown.log")); !strings.Contains(got, chowned) {
		t.Errorf("chown calls:\n%s\nwant the shadow file's too", got)
	}

	// A failed CREATE SHADOW stops the script before gfix -replica, and
	// the next start creates it.
	dir = t.TempDir()
	seed = filepath.Join(dir, seedTestDataDir, replicaSeedDirName)
	if err := os.MkdirAll(seed, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(seed, seedTestDatabase), "primary a")
	writeFile(t, filepath.Join(seed, replicaSeedShadowsName), seedTestDatabase)
	writeFile(t, filepath.Join(seed, replicaSeedManifestName), seedTestDatabase+"\n")
	output, err = seedScriptCommand(t, dir, replicaSeedScript(false), "STUB_FAIL_ISQL=1").CombinedOutput()
	if err == nil || strings.Contains(readFile(t, filepath.Join(dir, "gfix.log")), "-replica") {
		t.Fatalf("seed script = %v, gfix %q after a failed CREATE SHADOW; want a failure before -replica: %s",
			err, readFile(t, filepath.Join(dir, "gfix.log")), output)
	}
	if output, err = seedScriptCommand(t, dir, replicaSeedScript(false)).CombinedOutput(); err != nil {
		t.Fatalf("resumed seed script failed: %v: %s", err, output)
	}
	if !exists(filepath.Join(dir, seedTestShadowDir, seedTestDatabase)) || !exists(filepath.Join(dir, seedTestDataDir, replicaSeededMarkerName)) {
		t.Error("the resumed seed didn't create the shadow or write the seeded marker")
	}
}

func TestReplicaSeedScriptResumes(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, seedTestDataDir)
	seed := filepath.Join(data, replicaSeedDirName)
	if err := os.MkdirAll(seed, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(seed, seedTestSecurity), "primary security")
	writeFile(t, filepath.Join(seed, seedTestDatabase), "primary a")
	writeFile(t, filepath.Join(seed, replicaSeedManifestName), seedTestSecurity+"\n"+seedTestDatabase+"\n")

	// gfix -replica fails: stopped after moving the first file, no marker,
	// the manifest and the rest kept.
	output, err := seedScriptCommand(t, dir, replicaSeedScript(false), "STUB_FAIL_READ_ONLY=1").CombinedOutput()
	if err == nil {
		t.Fatalf("script succeeded although gfix -replica failed: %s", output)
	}
	if exists(filepath.Join(data, replicaSeededMarkerName)) {
		t.Fatal("seeded marker written after a failure")
	}
	if !exists(filepath.Join(seed, replicaSeedManifestName)) || !exists(filepath.Join(seed, seedTestDatabase)) {
		t.Fatal("the seed's manifest or remaining files were removed after a failure")
	}

	// The next start resumes, the first file being in place already.
	output, err = seedScriptCommand(t, dir, replicaSeedScript(false)).CombinedOutput()
	if err != nil {
		t.Fatalf("resumed script failed: %v: %s", err, output)
	}
	for name, want := range map[string]string{seedTestSecurity: "primary security", seedTestDatabase: "primary a"} {
		if got := readFile(t, filepath.Join(data, name)); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if !exists(filepath.Join(data, replicaSeededMarkerName)) {
		t.Error("seeded marker not written")
	}
}

func TestReplicaSeedScriptRefusesBadManifests(t *testing.T) {
	for name, manifest := range map[string]string{
		"path":         "../" + seedTestDatabase + "\n",
		"hidden":       replicaSeededMarkerName + "\n",
		"missing copy": "never-copied.fdb\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			seed := filepath.Join(dir, seedTestDataDir, replicaSeedDirName)
			if err := os.MkdirAll(seed, 0o755); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(seed, replicaSeedManifestName), manifest)
			output, err := seedScriptCommand(t, dir, replicaSeedScript(false)).CombinedOutput()
			if err == nil {
				t.Fatalf("manifest %q accepted: %s", manifest, output)
			}
			if exists(filepath.Join(dir, seedTestDataDir, replicaSeededMarkerName)) {
				t.Error("seeded marker written")
			}
		})
	}
}

// TestMajorUpgradeForgetsReplicaSeed checks that moving a major upgrade on
// to fresh storage clears the replica seed ID: the new primary PVC has no
// done marker for it, so the primary would wait for one forever.
func TestMajorUpgradeForgetsReplicaSeed(t *testing.T) {
	instance := replicationTestInstance(1)
	instance.Spec.Version = testFirebird5Version
	instance.Status.Upgrade = &kubebirdv1.UpgradeStatus{FromVersion: testFirebird4Version, ToVersion: testFirebird5Version,
		Stage: kubebirdv1.UpgradeStageReleasing}
	instance.Status.Replicas = 1
	instance.Status.Replication = &kubebirdv1.ReplicationStatus{
		PublishedDatabases: []string{testSecurityDatabase4},
		Replicas: []kubebirdv1.ReplicaStatus{
			{Name: testReplica0, State: kubebirdv1.ReplicaStateSeeding},
			{Name: testReplica1, State: kubebirdv1.ReplicaStateStreaming, Databases: []string{testSecurityDatabase4}},
		},
		SeedID: seedTestID,
		Seed: &kubebirdv1.ReplicaSeed{Replicas: []kubebirdv1.ReplicaSeedTarget{
			{Name: testReplica0, Databases: []string{testSecurityDatabase4}},
		}},
	}
	// The StatefulSet runs the new version already, so nothing is released.
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace},
		Spec: appsv1.StatefulSetSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: containerName, Image: testImage + ":" + testFirebird5Version}},
		}}},
	}
	r := replicationTestReconciler(t, instance, instance, sts)
	ctx := context.Background()

	handled, err := r.reconcileMajorUpgrade(ctx, instance)
	if handled || err != nil {
		t.Fatalf("reconcileMajorUpgrade = %v, %v; want the Restoring stage left to reconcileInstance", handled, err)
	}
	stored := &kubebirdv1.Instance{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(instance), stored); err != nil {
		t.Fatal(err)
	}
	if stored.Status.Upgrade.Stage != kubebirdv1.UpgradeStageRestoring {
		t.Errorf("upgrade stage = %s, want %s", stored.Status.Upgrade.Stage, kubebirdv1.UpgradeStageRestoring)
	}
	if stored.Status.Replication.SeedID != "" || stored.Status.Replication.Seed != nil {
		t.Errorf("replica seed kept: seedID %q, seed %+v", stored.Status.Replication.SeedID, stored.Status.Replication.Seed)
	}
	// Every replica's copies predate the restore: Failed, holding nothing,
	// to be seeded in full once the upgrade is done.
	if got := stored.Status.Replication.Replicas; len(got) != 2 {
		t.Fatalf("replica statuses = %+v, want both kept", got)
	}
	for _, replica := range stored.Status.Replication.Replicas {
		if replica.State != kubebirdv1.ReplicaStateFailed || len(replica.Databases) != 0 ||
			!strings.Contains(replica.Message, "Holds copies from Firebird "+testFirebird4Version) {
			t.Errorf("replica = %+v, want Failed with no database, saying why", replica)
		}
	}
	if stored.Status.Replicas != 0 || len(stored.Status.Replication.PublishedDatabases) != 0 {
		t.Errorf("status.replicas = %d, published = %v; want 0 and none",
			stored.Status.Replicas, stored.Status.Replication.PublishedDatabases)
	}
	if replicaTargets(stored) != nil && len(replicaTargets(stored)) != 0 {
		t.Errorf("replication.conf still lists replicas: %v", replicaTargets(stored))
	}
}

func TestForgetReplicaSeedWithoutReplication(t *testing.T) {
	instance := replicationTestInstance(0)
	forgetReplicaSeed(instance)
	if instance.Status.Replication != nil {
		t.Error("forgetReplicaSeed created status.replication")
	}
}
