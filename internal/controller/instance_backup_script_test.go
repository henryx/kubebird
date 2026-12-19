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
	"os"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// TestDatabaseBackupScript runs the delete-time backup Pod's script under
// sh with a stub gbak: every database in status.databases and the
// security database are backed up, but a missing security database (the
// Instance deleted before its Firebird pod ever started) is skipped
// instead of failing the Pod on every retry.
func TestDatabaseBackupScript(t *testing.T) {
	instance := &kubebirdv1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: testScheduleInstanceName, Namespace: resourceNamespace},
		Spec:       kubebirdv1.InstanceSpec{Image: testImage, Version: testVersion},
		Status:     kubebirdv1.InstanceStatus{Databases: []string{streamingTestDatabaseA}},
	}

	r := newS3ScriptRun(t)
	writeSecurityDatabase(t, r)
	if out, ok := r.run(databaseBackupScript(instance, testVersion)); !ok {
		t.Fatalf("script failed:\n%s", out)
	}
	want := []string{
		"-backup -verify " + r.path(primaryDataMountPath+"/"+streamingTestDatabaseA) + " " + r.path(instanceBackupDir()+"/"+backupFileName(streamingTestDatabaseA)),
		"-backup -verify " + r.path(primaryDataMountPath+"/security3.fdb") + " " + r.path(instanceBackupDir()+"/security3.fbk"),
	}
	if got := gbakCalls(t, r); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("gbak calls =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	// A failed backup still fails the Pod.
	failed := newS3ScriptRun(t)
	writeSecurityDatabase(t, failed)
	if out, ok := failed.run(databaseBackupScript(instance, testVersion), "STUB_GBAK_FAIL=1"); ok {
		t.Errorf("with gbak failing, script succeeded:\n%s", out)
	}

	instance.Status.Databases = nil
	r = newS3ScriptRun(t)
	out, ok := r.run(databaseBackupScript(instance, testVersion))
	if !ok || !strings.Contains(out, "No security database") {
		t.Fatalf("without a security database, script failed or didn't say so:\n%s", out)
	}
	if got := gbakCalls(t, r); len(got) != 0 {
		t.Errorf("without a security database, gbak calls = %v, want none", got)
	}
}

// gbakCalls returns the arguments of every call r's stub gbak logged.
func gbakCalls(t *testing.T, r *s3ScriptRun) []string {
	t.Helper()
	data, err := os.ReadFile(r.gbakLog)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// TestGbakRestoreArgs checks a restore skips the backup's shadows (-kill)
// unless the database asks for one, since gbak -create restores them, and
// takes the database out of replica mode only when gbak has the switch.
func TestGbakRestoreArgs(t *testing.T) {
	for _, shadow := range []bool{false, true} {
		for _, replicaSwitch := range []bool{false, true} {
			db := kubebirdv1.DatabaseSpec{Name: streamingTestDatabaseA, Shadow: shadow}
			args := gbakRestoreArgs(db, replicaSwitch, "OWNER", "pw", "/b/a.fbk", "/d/a.fdb")
			hasKill, hasReplicaNone := false, false
			for i, a := range args {
				if a == flagGbakKill {
					hasKill = true
				}
				if a == flagGbakReplica && i+1 < len(args) && args[i+1] == gbakReplicaNone {
					hasReplicaNone = true
				}
			}
			if hasKill == shadow {
				t.Errorf("shadow %v: -kill present = %v, want %v (args %v)", shadow, hasKill, !shadow, args)
			}
			if hasReplicaNone != replicaSwitch {
				t.Errorf("replicaSwitch %v: -replica none present = %v (args %v)", replicaSwitch, hasReplicaNone, args)
			}
			if last := args[len(args)-1]; last != "/d/a.fdb" {
				t.Errorf("shadow %v: last argument = %v, want the database path", shadow, last)
			}
		}
	}
}

// TestGbakHasReplicaSwitch checks -replica is only passed to a gbak that
// has it, Firebird 4.0 and later, judged by spec.version, else by the
// detected version.
func TestGbakHasReplicaSwitch(t *testing.T) {
	for _, tc := range []struct {
		spec, detected string
		want           bool
	}{
		{spec: testVersion, want: false},
		{spec: testFirebird4Version, want: true},
		{spec: testFirebird5Version, want: true},
		// An upgrade from 3.0: the restore runs on the new version.
		{spec: testFirebird4Version, detected: testVersion, want: true},
		{spec: testLatestVersion, detected: testFirebird5Version, want: true},
		{spec: testLatestVersion, detected: testVersion, want: false},
		{spec: testLatestVersion, want: false},
	} {
		instance := &kubebirdv1.Instance{
			Spec:   kubebirdv1.InstanceSpec{Version: tc.spec},
			Status: kubebirdv1.InstanceStatus{FirebirdVersion: tc.detected},
		}
		if got := gbakHasReplicaSwitch(instance); got != tc.want {
			t.Errorf("gbakHasReplicaSwitch(spec %q, detected %q) = %v, want %v", tc.spec, tc.detected, got, tc.want)
		}
	}
}

// TestRestoredShadowScript checks the shadow is only created when the
// restore didn't bring one back, and quotes are doubled at both levels
// (the CREATE SHADOW literal, then the EXECUTE STATEMENT string).
func TestRestoredShadowScript(t *testing.T) {
	script := restoredShadowScript(kubebirdv1.DatabaseSpec{Name: "o'k.fdb", Shadow: true})
	for _, want := range []string{
		"IF (NOT EXISTS(SELECT 1 FROM RDB$FILES WHERE RDB$SHADOW_NUMBER = 1)) THEN",
		"EXECUTE STATEMENT 'CREATE SHADOW 1 ''" + shadowDataMountPath + "/o''''k.fdb''';",
		"COMMIT;\nQUIT;\n",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("script lacks %q:\n%s", want, script)
		}
	}
}
