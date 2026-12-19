/*
Copyright 2026.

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
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// testReplicaBackupConn and testPrimaryBackupConn are the Services API
// connections the "test" Instance's backups go through, from a replica and
// from the primary.
const (
	testReplicaBackupConn = "test-ro/3050:service_mgr"
	testPrimaryBackupConn = "test/3050:service_mgr"
)

// fbsvcmgrProbeStub is a stand-in fbsvcmgr for backupSourceScript's probe:
// it appends its arguments to $FBSVCMGR_LOG and succeeds, unless its
// connection is the replicas' ("<name>-ro/...") and STUB_RO_DOWN is set.
const fbsvcmgrProbeStub = `
echo "$*" >> "$FBSVCMGR_LOG"
case "$1" in
  *-ro/*) [ -z "$STUB_RO_DOWN" ] || exit 1 ;;
esac
`

// replicaBackupTestInstance returns s3TestInstance (a local destination,
// and s3 when not nil) on Firebird 4.0, with a replica and scheduled
// backups taken from it.
func replicaBackupTestInstance(s3 *kubebirdv1.S3BackupSpec) *kubebirdv1.Instance {
	instance := s3TestInstance(s3)
	instance.Spec.Version = testFirebird4Version
	instance.Spec.Replicas = 1
	instance.Spec.Backup.Source = kubebirdv1.BackupSourceReplica
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{{Name: streamingTestDatabaseA}, {Name: streamingTestDatabaseB}}
	instance.Status.Databases = []string{streamingTestDatabaseA, streamingTestDatabaseB}
	return instance
}

// newReplicaBackupScriptRun is newS3ScriptRun with fbsvcmgrProbeStub on
// PATH too, logging to the returned file.
func newReplicaBackupScriptRun(t *testing.T) (*s3ScriptRun, string) {
	t.Helper()
	r := newS3ScriptRun(t)
	writeStub(t, r.bin, binFbsvcmgr, fbsvcmgrProbeStub)
	return r, filepath.Join(filepath.Dir(r.gbakLog), "fbsvcmgr.log")
}

func TestBackupFromReplica(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mutate   func(*kubebirdv1.Instance)
		expected bool
	}{
		{"source replica with a replica", func(*kubebirdv1.Instance) {}, true},
		{"no replicas", func(i *kubebirdv1.Instance) { i.Spec.Replicas = 0 }, false},
		{"source primary", func(i *kubebirdv1.Instance) { i.Spec.Backup.Source = kubebirdv1.BackupSourcePrimary }, false},
		{"source unset", func(i *kubebirdv1.Instance) { i.Spec.Backup.Source = "" }, false},
		{"physical mode", func(i *kubebirdv1.Instance) { i.Spec.Backup.Mode.Type = kubebirdv1.BackupModePhysical }, false},
		{"logical mode", func(i *kubebirdv1.Instance) { i.Spec.Backup.Mode.Type = kubebirdv1.BackupModeLogical }, true},
	} {
		instance := replicaBackupTestInstance(nil)
		tc.mutate(instance)
		if got := backupFromReplica(instance); got != tc.expected {
			t.Errorf("%s: backupFromReplica = %v, want %v", tc.name, got, tc.expected)
		}
	}
}

func TestReplicaBackupServiceConnection(t *testing.T) {
	instance := replicaBackupTestInstance(nil)
	if got, want := replicaBackupServiceConnection(instance), testReplicaBackupConn; got != want {
		t.Errorf("replicaBackupServiceConnection = %q, want %q", got, want)
	}
	// The replicas' own Service port, not the primary's.
	instance.Spec.Service.Port = 3051
	instance.Spec.Replication.Service.Port = 3052
	if got, want := replicaBackupServiceConnection(instance), "test-ro/3052:service_mgr"; got != want {
		t.Errorf("replicaBackupServiceConnection = %q, want %q", got, want)
	}
}

// TestScheduledBackupScriptFromReplica runs scheduledBackupScript under sh
// with spec.backup.source replica, against stub fbsvcmgr and gbak and a
// temporary backup volume: gbak streams each backup from the replicas'
// Service into the frequency's directory, or from the primary's when no
// replica answers, then expired backups are pruned.
func TestScheduledBackupScriptFromReplica(t *testing.T) {
	old := testTimestamp(time.Now().Add(-3 * time.Hour))
	hour := hourFrequency()

	// setup returns a run with the hourly directory holding an expired
	// backup, as reconcileScheduledBackupCronJob's mkdir and earlier runs
	// leave it.
	setup := func(t *testing.T) (*s3ScriptRun, string, string) {
		r, probeLog := newReplicaBackupScriptRun(t)
		dir := filepath.Join(r.volume, backupFrequencyHour)
		writeTestFile(t, filepath.Join(dir, "a-"+old+".fbk"), "old")
		return r, probeLog, dir
	}
	backups := func(t *testing.T, dir string) []string {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}

	for _, tc := range []struct {
		name, env, conn, message string
	}{
		{"from a replica", "", testReplicaBackupConn, "Backing up from a replica"},
		{"from the primary when no replica answers", "STUB_RO_DOWN=1", testPrimaryBackupConn, "No replica answered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, probeLog, dir := setup(t)
			out, ok := r.run(scheduledBackupScript(replicaBackupTestInstance(nil), hour),
				"SYSDBA_PASSWORD=s3cr3t", "FBSVCMGR_LOG="+probeLog, tc.env)
			if !ok {
				t.Fatalf("script failed:\n%s", out)
			}
			if !strings.Contains(out, tc.message) {
				t.Errorf("output doesn't say %q:\n%s", tc.message, out)
			}
			got := backups(t, dir)
			if len(got) != 2 || !strings.HasPrefix(got[0], "a-") || !strings.HasPrefix(got[1], "b-") ||
				strings.TrimPrefix(got[0], "a-") != strings.TrimPrefix(got[1], "b-") {
				t.Fatalf("backups = %v, want a's and b's of the same run, the expired one pruned", got)
			}
			data, _ := os.ReadFile(filepath.Join(dir, got[0]))
			want := "backup of -backup -se " + tc.conn + " " + r.path(path.Join(primaryDataMountPath, streamingTestDatabaseA)) +
				" stdout -user SYSDBA -password s3cr3t\ncomplete\n"
			if string(data) != want {
				t.Errorf("a's backup = %q, want %q", data, want)
			}
			probe, _ := os.ReadFile(probeLog)
			if want := testReplicaBackupConn + " -user SYSDBA -password s3cr3t -info_server_version\n"; string(probe) != want {
				t.Errorf("fbsvcmgr calls = %q, want only the probe %q", probe, want)
			}
		})
	}

	t.Run("fails, leaving no partial backup and pruning nothing, when gbak fails", func(t *testing.T) {
		r, probeLog, dir := setup(t)
		if out, ok := r.run(scheduledBackupScript(replicaBackupTestInstance(nil), hour),
			"SYSDBA_PASSWORD=s3cr3t", "FBSVCMGR_LOG="+probeLog, "STUB_GBAK_FAIL=1"); ok {
			t.Fatalf("script succeeded after a failed gbak:\n%s", out)
		}
		if got := backups(t, dir); len(got) != 1 || got[0] != "a-"+old+".fbk" {
			t.Errorf("backups = %v, want only the expired one, kept", got)
		}
	})

	t.Run("compresses each backup when compress is set", func(t *testing.T) {
		r, probeLog, dir := setup(t)
		instance := replicaBackupTestInstance(nil)
		instance.Spec.Backup.Compress = true
		if out, ok := r.run(scheduledBackupScript(instance, hour), "FBSVCMGR_LOG="+probeLog); !ok {
			t.Fatalf("script failed:\n%s", out)
		}
		got := backups(t, dir)
		if len(got) != 2 || !strings.HasSuffix(got[0], ".fbk.gz") || !strings.HasSuffix(got[1], ".fbk.gz") {
			t.Fatalf("backups = %v, want two .fbk.gz", got)
		}
		data, err := exec.Command("gzip", "-dc", filepath.Join(dir, got[0])).Output()
		if err != nil || !strings.HasSuffix(string(data), "complete\n") {
			t.Errorf("gunzipped backup = %q, %v, want the whole backup", data, err)
		}
	})
}

// TestScheduledBackupScriptFromPrimary checks a run backs up from the
// primary, through the server's own -action_backup, as without replicas,
// unless backupFromReplica: with replicas but source primary, and with
// source replica but no replicas.
func TestScheduledBackupScriptFromPrimary(t *testing.T) {
	primary := replicaBackupTestInstance(nil)
	primary.Spec.Backup.Source = kubebirdv1.BackupSourcePrimary
	noReplicas := replicaBackupTestInstance(nil)
	noReplicas.Spec.Replicas = 0
	for name, instance := range map[string]*kubebirdv1.Instance{"source primary": primary, "no replicas": noReplicas} {
		script := scheduledBackupScript(instance, hourFrequency())
		if strings.Contains(script, "-ro/") || strings.Contains(script, "$CONN") || strings.Contains(script, binGbak+" ") {
			t.Errorf("%s: script reaches the replicas or streams with gbak:\n%s", name, script)
		}
		if !strings.Contains(script, testPrimaryBackupConn+" -user SYSDBA -password \"$SYSDBA_PASSWORD\" -action_backup") {
			t.Errorf("%s: script doesn't back up through the primary's -action_backup:\n%s", name, script)
		}
	}
}

// TestStreamingScheduledBackupScriptFromReplica checks an s3-only
// Instance's runs stream their backups from a replica, or from the
// primary when none answers.
func TestStreamingScheduledBackupScriptFromReplica(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := replicaBackupTestInstance(s3)
	instance.Spec.Backup.Destinations = instance.Spec.Backup.Destinations[1:]

	for _, tc := range []struct{ name, env, conn string }{
		{"from a replica", "", testReplicaBackupConn},
		{"from the primary when no replica answers", "STUB_RO_DOWN=1", testPrimaryBackupConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, probeLog := newReplicaBackupScriptRun(t)
			out, ok := r.run(streamingScheduledBackupScript(instance, s3, hourFrequency()),
				"SYSDBA_PASSWORD=s3cr3t", "FBSVCMGR_LOG="+probeLog, tc.env)
			if !ok {
				t.Fatalf("script failed:\n%s", out)
			}
			got := r.objects()
			if len(got) != 2 {
				t.Fatalf("objects = %v, want a's and b's backup", got)
			}
			data, _ := os.ReadFile(r.object(got[0]))
			want := "backup of -backup -se " + tc.conn + " " + r.path(path.Join(primaryDataMountPath, streamingTestDatabaseA)) +
				" stdout -user SYSDBA -password s3cr3t\ncomplete\n"
			if string(data) != want {
				t.Errorf("a's backup = %q, want %q", data, want)
			}
		})
	}
}
