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
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
	"github.com/henryx/kubebird/internal/fence"
)

const (
	asyncTestSegment = "a.fdb.journal-000000007"
	// testReplicationName names the test Instance's replication Secret
	// and PVC.
	testReplicationName = "test-replication"
)

// asyncTestInstance returns an Instance with replicas in async mode,
// test-1-0 streaming every database.
func asyncTestInstance(replicas int32) *kubebirdv1.Instance {
	instance := withReplicaStates(replicationTestInstance(replicas, streamingTestDatabaseA), map[string]kubebirdv1.ReplicaState{
		testReplica0: kubebirdv1.ReplicaStateStreaming,
	})
	instance.Spec.Replication = kubebirdv1.ReplicationSpec{
		Mode: kubebirdv1.ReplicationModeAsync,
		Async: &kubebirdv1.AsyncReplicationSpec{
			Storage: kubebirdv1.StorageVolumeSpec{Class: "nfs", Size: resource.MustParse("5Gi")},
		},
	}
	return instance
}

const (
	asyncTestEpoch = "test-uid 1"
	// asyncTestNextEpoch is the volume's after a promotion.
	asyncTestNextEpoch = "test-uid 2\n"
	// asyncTestNoReplica is a promotion seen with no replica marked to
	// receive the segment: archiving nothing mustn't read as a success.
	asyncTestNoReplica = "an older one, no replica to ship to"
)

// claimArchive writes asyncTestEpoch next to the archive root, as
// security-database-init does, returning the primary's environment
// variable holding the same.
func claimArchive(t *testing.T, root string) string {
	t.Helper()
	writeFile(t, filepath.Join(filepath.Dir(root), replicationEpochFileName), asyncTestEpoch+"\n")
	return replicationEpochEnvName + "=" + asyncTestEpoch
}

// asyncTestMaxSpilled is the most segments the tests' spill directory holds.
const asyncTestMaxSpilled = 3

// asyncTestContent is asyncTestSegment's.
const asyncTestContent = "segment content"

// archiveArgs returns sh's arguments running asyncArchiveScript for the
// segment, as replication.conf does.
func archiveArgs(root, segment string) []string {
	return []string{"-c", asyncArchiveScript, "sh", segment, filepath.Base(segment), root, streamingTestDatabaseA,
		root + ".replicas", filepath.Dir(spillDir(root)), strconv.Itoa(asyncTestMaxSpilled)}
}

// spillDir returns a.fdb's spill directory for the archive root.
func spillDir(root string) string {
	return filepath.Join(filepath.Dir(root), "spill", streamingTestDatabaseA)
}

// drainSpill runs asyncArchiveScript's --drain, returning what it added to
// replication.log.
func drainSpill(t *testing.T, root string) string {
	t.Helper()
	log := filepath.Join(t.TempDir(), "replication.log")
	writeFile(t, log, "")
	cmd := exec.Command("sh", "-c", asyncArchiveScript, "sh", "--drain", root, root+".replicas",
		filepath.Dir(spillDir(root)), log, primaryDataMountPath)
	cmd.Env = append(os.Environ(), replicationEpochEnvName+"="+asyncTestEpoch)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("drain: %v\n%s", err, out)
	}
	return readFile(t, log)
}

// runArchiveScript runs asyncArchiveScript for the database a.fdb under sh,
// with the archive root at root, the segment at segment, and the replica
// list at root's sibling "replicas" (none written: nothing deleted).
func runArchiveScript(t *testing.T, root, segment string) error {
	t.Helper()
	cmd := exec.Command("sh", archiveArgs(root, segment)...)
	cmd.Env = append(os.Environ(), claimArchive(t, root))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Logf("archive script output:\n%s", out)
	}
	return err
}

// TestAsyncArchiveScript checks the archive command copies a segment to
// every replica marked as holding its database, and only those, leaving
// no temporary file.
func TestAsyncArchiveScript(t *testing.T) {
	root := t.TempDir()
	journal := t.TempDir()
	segment := filepath.Join(journal, asyncTestSegment)
	writeFile(t, segment, asyncTestContent)
	marked := filepath.Join(root, testReplica0, streamingTestDatabaseA)
	unmarked := filepath.Join(root, testReplica1, streamingTestDatabaseA)
	otherDatabase := filepath.Join(root, testReplica2, "b.fdb")
	for _, dir := range []string{marked, unmarked, otherDatabase} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(t, filepath.Join(marked, replicaReceiveMarkerName), "")
	writeFile(t, filepath.Join(otherDatabase, replicaReceiveMarkerName), "")

	if err := runArchiveScript(t, root, segment); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(marked, asyncTestSegment)); got != asyncTestContent {
		t.Errorf("marked replica's copy = %q", got)
	}
	for _, dir := range []string{unmarked, otherDatabase} {
		if exists(filepath.Join(dir, asyncTestSegment)) {
			t.Errorf("segment copied to %s, which isn't marked for a.fdb", dir)
		}
	}
	if got := dirNames(t, marked); !slices.Equal(got, []string{replicaReceiveMarkerName, asyncTestSegment}) {
		t.Errorf("marked replica's directory = %v, want only the marker and the segment", got)
	}
	if got := dirNames(t, filepath.Join(root, testReplica0)); !slices.Equal(got, []string{streamingTestDatabaseA}) {
		t.Errorf("temporary copy left behind: replica directory = %v", got)
	}

	// Run again (Firebird retrying): a copy already there is kept, one the
	// replica applied and deleted meanwhile is copied again.
	writeFile(t, filepath.Join(marked, asyncTestSegment), "kept")
	if err := runArchiveScript(t, root, segment); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(marked, asyncTestSegment)); got != "kept" {
		t.Errorf("existing copy = %q, want it kept", got)
	}
	if err := os.Remove(filepath.Join(marked, asyncTestSegment)); err != nil {
		t.Fatal(err)
	}
	if err := runArchiveScript(t, root, segment); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(marked, asyncTestSegment)) {
		t.Error("segment not copied again after the replica deleted it")
	}

	// No replica at all: nothing to do, and no failure.
	if err := runArchiveScript(t, t.TempDir(), segment); err != nil {
		t.Errorf("archive script failed with no replica: %v", err)
	}

	// A copy that fails is spilled, so commits don't wait for it.
	if os.Geteuid() != 0 {
		if err := os.Remove(filepath.Join(marked, asyncTestSegment)); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(marked, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(marked, 0o755) })
		if err := runArchiveScript(t, root, segment); err != nil {
			t.Errorf("archive script failed instead of spilling: %v", err)
		}
		if got := readFile(t, filepath.Join(spillDir(root), asyncTestSegment)); got != asyncTestContent {
			t.Errorf("spilled segment = %q", got)
		}

	}
}

// TestAsyncArchiveScriptStagesOutsideSource checks the temporary copy of a
// segment is never in the replica's source directory: a replica opens every
// file there, hidden ones too, and one renamed between its listing and its
// open failed the replica (confirmed against 5.0.4). A stub mv records the
// source directory's content just before the rename.
func TestAsyncArchiveScriptStagesOutsideSource(t *testing.T) {
	realMv, err := exec.LookPath("mv")
	if err != nil {
		t.Skip("no mv on PATH")
	}
	root := t.TempDir()
	segment := filepath.Join(t.TempDir(), asyncTestSegment)
	writeFile(t, segment, asyncTestContent)
	source := filepath.Join(root, testReplica0, streamingTestDatabaseA)
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(source, replicaReceiveMarkerName), "")
	stubs := t.TempDir()
	listing := filepath.Join(t.TempDir(), "listing")
	writeStub(t, stubs, "mv", "ls -A \"$(dirname \"$3\")\" > "+shellQuote(listing)+
		"\nexec "+shellQuote(realMv)+" \"$@\"\n")

	cmd := exec.Command("sh", archiveArgs(root, segment)...)
	cmd.Env = append(os.Environ(), claimArchive(t, root), "PATH="+stubs+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("archive script: %v\n%s", err, out)
	}
	if got := strings.Fields(readFile(t, listing)); !slices.Equal(got, []string{replicaReceiveMarkerName}) {
		t.Errorf("source directory before the rename = %v, want only the marker", got)
	}
	if got := readFile(t, filepath.Join(source, asyncTestSegment)); got != asyncTestContent {
		t.Errorf("replica's copy = %q", got)
	}
}

// TestAsyncArchiveScriptHungVolume checks every access the archive command
// makes to the replication volume is bounded, and that one timing out
// spills the segment: a hard NFS mount whose server is unreachable hangs
// rather than fails, and a hung archive command stopped the primary
// (confirmed against 4.0.3 and 5.0.4). Each command touching the volume is
// replaced in turn by a stub that hangs, and a stub timeout runs the real
// one with a short bound; a check timing out must not read as false (a
// missing marker would skip the replica and report the segment archived).
func TestAsyncArchiveScriptHungVolume(t *testing.T) {
	realTimeout, err := exec.LookPath("timeout")
	if err != nil {
		t.Skip("no timeout on PATH")
	}
	for hung := range strings.FieldsSeq("cat find test rm cp mv") {
		t.Run(hung, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "archive")
			segment := filepath.Join(t.TempDir(), asyncTestSegment)
			writeFile(t, segment, asyncTestContent)
			for _, replica := range []string{testReplica0, testReplica1} {
				dir := filepath.Join(root, replica, streamingTestDatabaseA)
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, filepath.Join(dir, replicaReceiveMarkerName), "")
			}
			// testReplica1 is scaled away, so the script deletes its
			// directory (rm) before delivering to testReplica0.
			writeFile(t, root+".replicas", testReplica0+"\n")

			stubs := t.TempDir()
			// "timeout -k 1 <seconds> <command>...": the same, bounded at
			// a fraction of a second.
			writeStub(t, stubs, "timeout", "shift 3\nexec "+shellQuote(realTimeout)+" -k 1 0.3 \"$@\"\n")
			real, err := exec.LookPath(hung)
			if err != nil {
				t.Skipf("no %s on PATH", hung)
			}
			writeStub(t, stubs, hung, "case \"$*\" in */archive*|*"+replicationEpochFileName+"*) exec sleep 30 ;; esac\n"+
				"exec "+shellQuote(real)+" \"$@\"\n")

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "sh", archiveArgs(root, segment)...)
			cmd.Env = append(os.Environ(), claimArchive(t, root), "PATH="+stubs+string(os.PathListSeparator)+os.Getenv("PATH"))
			// A hung stub left behind holds the output pipe open.
			cmd.WaitDelay = time.Second
			start := time.Now()
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("archive script still running after 10s with %s hung: an access isn't bounded\n%s", hung, out)
			}
			if err != nil {
				t.Fatalf("archive script failed with %s hung, so commits would wait: %v\n%s", hung, err, out)
			}
			if got := readFile(t, filepath.Join(spillDir(root), asyncTestSegment)); got != asyncTestContent {
				t.Errorf("spilled segment = %q with %s hung", got, hung)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Errorf("archive script took %s with %s hung", elapsed, hung)
			}
		})
	}
}

func TestAsyncReplicationConfig(t *testing.T) {
	instance := asyncTestInstance(2)
	want := `# Generated by Kubebird: changes are overwritten.

database = /var/lib/firebird/data/security4.fdb
{
	journal_directory = /var/lib/firebird/data/.kubebird-journal/security4.fdb
	journal_archive_command = /opt/firebird/kubebird-replication/kubebird-archive.sh $(pathname) $(filename) /var/lib/firebird/replication/archive security4.fdb /opt/firebird/kubebird-replication/replicas /var/lib/firebird/data/.kubebird-spill 64
	journal_archive_timeout = 60
	journal_segment_count = 64
}

database = /var/lib/firebird/data/a.fdb
{
	journal_directory = /var/lib/firebird/data/.kubebird-journal/a.fdb
	journal_archive_command = /opt/firebird/kubebird-replication/kubebird-archive.sh $(pathname) $(filename) /var/lib/firebird/replication/archive a.fdb /opt/firebird/kubebird-replication/replicas /var/lib/firebird/data/.kubebird-spill 64
	journal_archive_timeout = 60
	journal_segment_count = 64
}
`
	if got := replicationConfig(instance, replicationTestPassword); got != want {
		t.Errorf("async replication.conf =\n%s\nwant\n%s", got, want)
	}

	// The settings come from spec.replication.async.
	instance.Spec.Replication.Async.ArchiveTimeoutSeconds = 5
	instance.Spec.Replication.Async.MaxPendingSegments = 200
	got := replicationConfig(instance, replicationTestPassword)
	if !strings.Contains(got, "journal_archive_timeout = 5\n") || !strings.Contains(got, "journal_segment_count = 200\n") {
		t.Errorf("async replication.conf ignores the settings:\n%s", got)
	}
	if strings.Contains(got, replicationTestPassword) {
		t.Error("async replication.conf holds the SYSDBA password")
	}

	// A database no replica holds or is seeded with isn't journaled.
	instance.Status.Databases = append(instance.Status.Databases, "b.fdb")
	if got := replicationConfig(instance, replicationTestPassword); strings.Contains(got, "b.fdb") {
		t.Errorf("async replication.conf journals a database no replica holds:\n%s", got)
	}
}

func TestAsyncReplicationInitScript(t *testing.T) {
	got := asyncReplicationInitScript(asyncTestInstance(1))
	dirs := "'/var/lib/firebird/replication/archive' '/var/lib/firebird/data/.kubebird-journal' " +
		"'/var/lib/firebird/data/.kubebird-journal/security4.fdb' '/var/lib/firebird/data/.kubebird-journal/a.fdb'"
	if want := "mkdir -p " + dirs + "\nchown firebird:firebird " + dirs + "\n" + replicationEpochScript; got != want {
		t.Errorf("init script =\n%s\nwant\n%s", got, want)
	}

	// Before the first seed no database is journaled: the script still
	// runs, creating the archive and journal roots (found on Kind, where
	// it chowned a journal root it never created).
	instance := asyncTestInstance(1)
	instance.Status.Replication.Replicas[0].State = kubebirdv1.ReplicaStatePending
	instance.Status.Replication.Replicas[0].Databases = nil
	if !strings.HasPrefix(asyncReplicationInitScript(instance), "rm -rf '"+replicationSpillDir+"'\n") {
		t.Error("segments spilled by an earlier use of async mode aren't deleted")
	}
	if journaled := asyncJournaledDatabases(instance); len(journaled) != 0 {
		t.Fatalf("journaled databases = %v, want none", journaled)
	}
	dir := t.TempDir()
	script := strings.ReplaceAll(asyncReplicationInitScript(instance), replicationDataMountPath, filepath.Join(dir, "replication"))
	cmd := seedScriptCommand(t, dir, script)
	cmd.Env = append(cmd.Environ(), replicationEpochEnvName+"="+replicationEpoch(instance))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("init script failed: %v\n%s", err, out)
	}
	for _, sub := range []string{"replication/archive", "data/" + replicationJournalDirName} {
		if info, err := os.Stat(filepath.Join(dir, sub)); err != nil || !info.IsDir() {
			t.Errorf("%s not created: %v", sub, err)
		}
	}
	if got := readFile(t, filepath.Join(dir, "chown.log")); !strings.Contains(got, filepath.Join(dir, "data", replicationJournalDirName)) {
		t.Errorf("chown calls:\n%s\nwant the journal root chowned", got)
	}
}

// TestReplicationEpochScript checks a primary claims the volume over an
// older epoch, another Instance's or a damaged one, never a newer one.
func TestReplicationEpochScript(t *testing.T) {
	const own = "uid 10"
	for _, c := range []struct{ name, volume, want string }{
		{"new volume", "", own},
		{"restarted", own, own},
		{"just promoted", "uid 9", own},
		{"old primary restarted", "uid 11", "uid 11"},
		{"left by an earlier Instance", "uid0 99", own},
		{"damaged", "uid x", own},
	} {
		dir := t.TempDir()
		file := filepath.Join(dir, replicationEpochFileName)
		if c.volume != "" {
			writeFile(t, file, c.volume+"\n")
		}
		cmd := exec.Command("sh", "-c", "set -e\n"+strings.ReplaceAll(replicationEpochScript, replicationDataMountPath, dir))
		cmd.Env = append(os.Environ(), replicationEpochEnvName+"="+own)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Errorf("%s: %v\n%s", c.name, err, out)
		}
		if got := readFile(t, file); got != c.want+"\n" {
			t.Errorf("%s: epoch = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestAsyncArchiveScriptEpoch checks a primary of another epoch than the
// volume's delivers nothing, fails, so it keeps its segments, and deletes
// no replica's directory; a promotion during the copy counts too.
func TestAsyncArchiveScriptEpoch(t *testing.T) {
	realCp, err := exec.LookPath("cp")
	if err != nil {
		t.Skip("no cp on PATH")
	}
	for _, c := range []struct{ name, volume, own, promotedDuring string }{
		{"an older one", asyncTestNextEpoch, asyncTestEpoch, ""},
		{"an earlier Instance's", "uid0 1\n", asyncTestEpoch, ""},
		{"none in the pod", "\n", "", ""},
		{asyncTestNoReplica, asyncTestNextEpoch, asyncTestEpoch, ""},
		{"promoted during the copy", asyncTestEpoch + "\n", asyncTestEpoch, asyncTestNextEpoch},
	} {
		root := filepath.Join(t.TempDir(), "archive")
		segment := filepath.Join(t.TempDir(), asyncTestSegment)
		writeFile(t, segment, asyncTestContent)
		dir := filepath.Join(root, testReplica0, streamingTestDatabaseA)
		// Unknown to this primary's replica list.
		added := filepath.Join(root, testReplica1)
		for _, d := range []string{dir, added} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if c.name == asyncTestNoReplica {
			writeFile(t, root+".replicas", testReplica0+"\n"+testReplica1+"\n")
		} else {
			writeFile(t, filepath.Join(dir, replicaReceiveMarkerName), "")
		}
		epoch := filepath.Join(filepath.Dir(root), replicationEpochFileName)
		if c.volume != "" {
			writeFile(t, epoch, c.volume)
		}
		stubs := t.TempDir()
		if c.promotedDuring != "" {
			writeStub(t, stubs, "cp", "echo '"+strings.TrimSpace(c.promotedDuring)+"' > "+shellQuote(epoch)+"\nexec "+shellQuote(realCp)+" \"$@\"\n")
		} else if c.name != asyncTestNoReplica {
			writeFile(t, root+".replicas", testReplica0+"\n")
		}
		cmd := exec.Command("sh", archiveArgs(root, segment)...)
		cmd.Env = append(os.Environ(), replicationEpochEnvName+"="+c.own,
			"PATH="+stubs+string(os.PathListSeparator)+os.Getenv("PATH"))
		if err := cmd.Run(); err == nil {
			t.Errorf("%s: archived, so Firebird would drop the segment", c.name)
		}
		if exists(filepath.Join(dir, asyncTestSegment)) {
			t.Errorf("%s: the segment reached the replica", c.name)
		}
		if exists(filepath.Join(spillDir(root), asyncTestSegment)) {
			t.Errorf("%s: spilled, so Firebird would drop the segment", c.name)
		}
		if !exists(added) {
			t.Errorf("%s: a replica's directory was deleted", c.name)
		}
	}
}

// spillTestVolume returns an archive root with one replica holding a.fdb,
// and the function that ships segment n.
func spillTestVolume(t *testing.T) (root, source string, ship func(n int)) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "archive")
	source = filepath.Join(root, testReplica0, streamingTestDatabaseA)
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(source, replicaReceiveMarkerName), "")
	journal := t.TempDir()
	return root, source, func(n int) {
		t.Helper()
		segment := filepath.Join(journal, spillTestSegment(n))
		writeFile(t, segment, strconv.Itoa(n))
		if err := runArchiveScript(t, root, segment); err != nil {
			t.Fatalf("segment %d: %v", n, err)
		}
	}
}

func spillTestSegment(n int) string {
	return fmt.Sprintf("a.fdb.journal-%09d", n)
}

// TestAsyncSpillKeepsOrder checks segments wait in the spill directory
// while the volume is away, and behind those already waiting once it's
// back, and that the drain delivers them oldest first, stopping at the
// first it can't.
func TestAsyncSpillKeepsOrder(t *testing.T) {
	root, source, ship := spillTestVolume(t)
	away := root + ".away"
	if err := os.Rename(root, away); err != nil {
		t.Fatal(err)
	}
	ship(9)
	ship(10)
	drainSpill(t, root)
	if err := os.Rename(away, root); err != nil {
		t.Fatal(err)
	}
	ship(11)
	waiting := []string{spillTestSegment(9), spillTestSegment(10), spillTestSegment(11)}
	if got := dirNames(t, spillDir(root)); !slices.Equal(got, waiting) {
		t.Fatalf("spilled = %v, want %v", got, waiting)
	}
	if exists(filepath.Join(source, spillTestSegment(11))) {
		t.Fatal("a segment overtook the spilled ones")
	}

	// The second can't be delivered: the third must not be either.
	blocked := filepath.Join(root, testReplica0, "."+streamingTestDatabaseA+"."+spillTestSegment(10)+".tmp")
	if err := os.MkdirAll(filepath.Join(blocked, spillTestSegment(10)), 0o755); err != nil {
		t.Fatal(err)
	}
	if log := drainSpill(t, root); log != "" {
		t.Errorf("drain logged %q", log)
	}
	if got := dirNames(t, spillDir(root)); !slices.Equal(got, waiting[1:]) {
		t.Errorf("left after a failed delivery = %v, want %v", got, waiting[1:])
	}
	if exists(filepath.Join(source, spillTestSegment(11))) {
		t.Error("a segment overtook the one that failed")
	}
	if err := os.RemoveAll(blocked); err != nil {
		t.Fatal(err)
	}
	drainSpill(t, root)
	if got, want := dirNames(t, source), append([]string{replicaReceiveMarkerName}, waiting...); !slices.Equal(got, want) {
		t.Errorf("replica's segments = %v, want %v", got, want)
	}
	ship(12)
	if got := dirNames(t, spillDir(root)); len(got) != 0 || !exists(filepath.Join(source, spillTestSegment(12))) {
		t.Errorf("once drained: spilled %v, want segment 12 shipped directly", got)
	}
}

// TestAsyncSpillOverflow checks that past the limit every segment is
// dropped, the error having the replicas seeded again logged only once the
// volume is back, and once, and segments shipped directly after that.
func TestAsyncSpillOverflow(t *testing.T) {
	root, source, ship := spillTestVolume(t)
	away := root + ".away"
	if err := os.Rename(root, away); err != nil {
		t.Fatal(err)
	}
	epoch := filepath.Join(filepath.Dir(root), replicationEpochFileName)
	for n := range asyncTestMaxSpilled + 2 {
		ship(n)
	}
	if got := dirNames(t, spillDir(root)); !slices.Equal(got, []string{replicationOverflowName}) {
		t.Errorf("past the limit: spill directory = %v, want only the marker", got)
	}
	if err := os.Remove(epoch); err != nil {
		t.Fatal(err)
	}
	if log := drainSpill(t, root); log != "" {
		t.Errorf("logged while the volume is away: %q", log)
	}

	claimArchive(t, root)
	if err := os.Rename(away, root); err != nil {
		t.Fatal(err)
	}
	log := drainSpill(t, root)
	errs := parseReplicationLog(log)
	if len(errs) != 1 || errs[0].database != streamingTestDatabaseA || errs[0].host != "" || transientAsyncLogError(errs[0]) {
		t.Fatalf("logged %+v, want one error on a.fdb:\n%s", errs, log)
	}
	instance := asyncTestInstance(1)
	if !applyReplicationLogErrors(instance, errs) || instance.Status.Replication.Replicas[0].State != kubebirdv1.ReplicaStateFailed {
		t.Errorf("replica after the error = %+v, want it Failed", instance.Status.Replication.Replicas[0])
	}
	if log := drainSpill(t, root); log != "" {
		t.Errorf("logged again: %q", log)
	}
	ship(20)
	if !exists(filepath.Join(source, spillTestSegment(20))) {
		t.Error("not shipping again after the overflow")
	}
}

// TestAsyncSpillEpoch checks an old primary's spilled segments are never
// delivered, but kept.
func TestAsyncSpillEpoch(t *testing.T) {
	root, source, ship := spillTestVolume(t)
	if err := os.Rename(root, root+".away"); err != nil {
		t.Fatal(err)
	}
	ship(1)
	if err := os.Rename(root+".away", root); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(filepath.Dir(root), replicationEpochFileName), asyncTestNextEpoch)
	drainSpill(t, root)
	if exists(filepath.Join(source, spillTestSegment(1))) || !exists(filepath.Join(spillDir(root), spillTestSegment(1))) {
		t.Error("an old primary's spilled segment was delivered, or lost")
	}
}

// TestSpillDrainCommand checks the drain runs next to the server, fenced
// or not, only in async mode, and that the container still ends with it.
func TestSpillDrainCommand(t *testing.T) {
	command := func(instance *kubebirdv1.Instance) []string {
		return replicationTestStatefulSet(t, replicationTestReconciler(t, instance), instance).Spec.Template.Spec.Containers[0].Command
	}
	prefix := []string{"tini", "--", "sh", "-c", replicationDrainLoop, "sh"}
	instance := asyncTestInstance(1)
	if got, want := command(instance), append(slices.Clone(prefix), fence.WrapperCommand()[2:]...); !slices.Equal(got, want) {
		t.Errorf("fenced command = %q, want %q", got, want)
	}
	instance.Spec.Replication.Failover.Enabled = ptr.To(false)
	if got, want := command(instance), append(slices.Clone(prefix), "entrypoint.sh", "firebird"); !slices.Equal(got, want) {
		t.Errorf("command without failover = %q, want %q", got, want)
	}
	instance = replicaTestInstance(1)
	instance.Spec.Replication.Failover.Enabled = ptr.To(false)
	if got := command(instance); got != nil {
		t.Errorf("command in sync mode = %q, want the image's", got)
	}

	// The loop itself, with a stub script and sleep.
	dir := t.TempDir()
	writeStub(t, dir, "sleep", "exec /bin/sleep 0.1\n")
	writeStub(t, dir, "archive", "echo \"$*\" >> "+shellQuote(filepath.Join(dir, "calls"))+"\n")
	cmd := exec.Command("sh", "-c", strings.ReplaceAll(replicationDrainLoop, replicationArchiveScriptPath, filepath.Join(dir, "archive")),
		"sh", "sh", "-c", "/bin/sleep 1; kill $(jobs -p) 2>/dev/null; exit 7")
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	t.Cleanup(func() { _ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) })
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 7 {
		t.Errorf("server's exit = %v, want its status 7", err)
	}
	want := strings.Join([]string{"--drain", replicationArchiveRoot, replicationReplicasPath, replicationSpillDir,
		replicationLogMountPath, primaryDataMountPath}, " ")
	if calls := strings.Split(strings.TrimSpace(readFile(t, filepath.Join(dir, "calls"))), "\n"); len(calls) < 2 || calls[0] != want {
		t.Errorf("drain calls = %q, want several %q", calls, want)
	}
}

func TestMutateStatefulSetAsyncReplication(t *testing.T) {
	// Sync mode: none of async's mounts.
	syncInstance := replicationTestInstance(1, streamingTestDatabaseA)
	sts := replicationTestStatefulSet(t, replicationTestReconciler(t, syncInstance), syncInstance)
	if slices.ContainsFunc(sts.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == replicationDataVolumeName }) {
		t.Error("sync mode mounts the replication volume")
	}

	instance := asyncTestInstance(1)
	r := replicationTestReconciler(t, instance)
	template := replicationTestStatefulSet(t, r, instance).Spec.Template
	if got, want := template.Annotations[replicationConfigAnnotationKey],
		sha256Hex(replicationConfig(instance, replicationTestPassword)+asyncArchiveScript); got != want {
		t.Errorf("replication config hash = %q, want the config's and the archive command's", got)
	}
	if !slices.ContainsFunc(template.Spec.Volumes, func(v corev1.Volume) bool {
		return v.Name == replicationDataVolumeName && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == testReplicationName
	}) {
		t.Errorf("volumes = %+v, want the test-replication PVC", template.Spec.Volumes)
	}
	if !slices.ContainsFunc(template.Spec.Volumes, func(v corev1.Volume) bool {
		return v.Name == replicationVolumeName && v.Secret != nil && v.Secret.DefaultMode != nil && *v.Secret.DefaultMode == 0o555
	}) {
		t.Errorf("volumes = %+v, want the replication Secret executable", template.Spec.Volumes)
	}
	mounts := template.Spec.Containers[0].VolumeMounts
	for _, want := range []corev1.VolumeMount{
		{Name: replicationVolumeName, MountPath: replicationAsyncDir, ReadOnly: true},
		{Name: replicationDataVolumeName, MountPath: replicationDataMountPath},
	} {
		if !hasVolumeMount(mounts, want) {
			t.Errorf("firebird container mounts = %+v, want %+v", mounts, want)
		}
	}
	init := template.Spec.InitContainers[len(template.Spec.InitContainers)-1]
	if init.Name != securityDatabaseInitContainerName ||
		!hasVolumeMount(init.VolumeMounts, corev1.VolumeMount{Name: replicationDataVolumeName, MountPath: replicationDataMountPath}) {
		t.Errorf("security-database-init mounts = %+v, want the replication volume", init.VolumeMounts)
	}
	for _, c := range []corev1.Container{init, template.Spec.Containers[0]} {
		if !slices.Contains(c.Env, corev1.EnvVar{Name: replicationEpochEnvName, Value: replicationEpoch(instance)}) {
			t.Errorf("%s env = %+v, want the epoch", c.Name, c.Env)
		}
	}
	if !strings.HasSuffix(init.Command[2], asyncReplicationInitScript(instance)) {
		t.Errorf("security-database-init script doesn't end with the async directories:\n%s", init.Command[2])
	}
}

// hasVolumeMount reports whether mounts holds want, comparing what the
// pod templates set.
func hasVolumeMount(mounts []corev1.VolumeMount, want corev1.VolumeMount) bool {
	return slices.ContainsFunc(mounts, func(m corev1.VolumeMount) bool {
		return m.Name == want.Name && m.MountPath == want.MountPath && m.SubPath == want.SubPath && m.ReadOnly == want.ReadOnly
	})
}

func TestReconcileReplicationSecretAsync(t *testing.T) {
	ctx := context.Background()
	instance := asyncTestInstance(1)
	r := replicationTestReconciler(t, instance)
	if err := r.reconcileReplicationSecret(ctx, instance, replicationTestPassword); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{}
	if err := r.Get(ctx, client.ObjectKey{Name: testReplicationName, Namespace: instance.Namespace}, secret); err != nil {
		t.Fatal(err)
	}
	if got := string(secret.Data[replicationArchiveScriptKey]); got != asyncArchiveScript {
		t.Errorf("archive command = %q, want asyncArchiveScript", got)
	}
	if got := string(secret.Data[replicationSecretKey]); got != asyncReplicationConfig(instance) {
		t.Errorf("replication.conf = %q, want the async config", got)
	}

	// The replica list follows spec.replicas without changing the hash,
	// so the primary doesn't restart.
	if got := string(secret.Data[replicationReplicasKey]); got != testReplica0+"\n" {
		t.Errorf("replica list = %q, want %s", got, testReplica0)
	}
	hash := replicationConfigHash(instance, replicationTestPassword)
	instance.Spec.Replicas = 3
	if err := r.reconcileReplicationSecret(ctx, instance, replicationTestPassword); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(secret), secret); err != nil {
		t.Fatal(err)
	}
	if got, want := string(secret.Data[replicationReplicasKey]), testReplica0+"\n"+testReplica1+"\n"+testReplica2+"\n"; got != want {
		t.Errorf("replica list = %q, want %q", got, want)
	}
	if replicationConfigHash(instance, replicationTestPassword) != hash {
		t.Error("scaling changed the replication config hash")
	}
}

// TestAsyncArchiveScriptScaledAway checks the archive command deletes the
// directory of a replica no longer listed, and keeps delivering to the
// others.
func TestAsyncArchiveScriptScaledAway(t *testing.T) {
	root := filepath.Join(t.TempDir(), "archive")
	segment := filepath.Join(t.TempDir(), asyncTestSegment)
	writeFile(t, segment, asyncTestContent)
	for _, replica := range []string{testReplica0, testReplica1} {
		dir := filepath.Join(root, replica, streamingTestDatabaseA)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(dir, replicaReceiveMarkerName), "")
	}
	writeFile(t, root+".replicas", testReplica0+"\n")
	if err := runArchiveScript(t, root, segment); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(root, testReplica0, streamingTestDatabaseA, asyncTestSegment)) {
		t.Error("segment not copied to the listed replica")
	}
	if exists(filepath.Join(root, testReplica1)) {
		t.Error("the scaled away replica's directory was kept")
	}
}

func TestMutateReplicaStatefulSetAsync(t *testing.T) {
	// Sync mode: no replica replication.conf, no archive mount.
	syncInstance := replicationTestInstance(1, streamingTestDatabaseA)
	r := replicationTestReconciler(t, syncInstance)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: syncInstance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, syncInstance, nil); err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(sts.Spec.Template.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == replicationDataVolumeName }) {
		t.Error("sync replicas mount the replication volume")
	}
	if slices.ContainsFunc(sts.Spec.Template.Spec.Containers[0].VolumeMounts, func(m corev1.VolumeMount) bool {
		return m.MountPath == replicationMountPath
	}) {
		t.Error("sync replicas get a replication.conf")
	}

	instance := asyncTestInstance(1)
	sts = &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateReplicaStatefulSet(sts, instance, nil); err != nil {
		t.Fatal(err)
	}
	spec := sts.Spec.Template.Spec
	if !slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool {
		return v.Name == replicationDataVolumeName && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == testReplicationName
	}) {
		t.Errorf("volumes = %+v, want the replication PVC", spec.Volumes)
	}
	if init := spec.InitContainers[1]; !strings.HasSuffix(init.Command[2], replicationLogInitScript()) {
		t.Errorf("replica security-database-init doesn't create replication.log:\n%s", init.Command[2])
	}
	if !hasVolumeMount(spec.Containers[0].VolumeMounts, corev1.VolumeMount{
		Name: replicaDataVolumeName, MountPath: replicationLogMountPath, SubPath: replicationLogFileName,
	}) || !hasVolumeMount(spec.Containers[0].VolumeMounts, corev1.VolumeMount{
		Name: replicaDataVolumeName, MountPath: replicationMountPath, SubPath: replicaReplicationConfFileName, ReadOnly: true,
	}) {
		t.Errorf("replica firebird mounts = %+v, want replication.log and replication.conf from its data PVC",
			spec.Containers[0].VolumeMounts)
	}
	seed := spec.InitContainers[2]
	if seed.Name != replicaSeedContainerName || seed.Command[2] != replicaSeedScript(true) {
		t.Errorf("init container %s doesn't run the async seed script", seed.Name)
	}
	for _, c := range []corev1.Container{seed, spec.Containers[0]} {
		if !slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool {
			return m.Name == replicationDataVolumeName && m.MountPath == replicationDataMountPath && m.SubPathExpr == "archive/$(POD_NAME)"
		}) {
			t.Errorf("%s mounts = %+v, want its archive directory", c.Name, c.VolumeMounts)
		}
		if !slices.ContainsFunc(c.Env, func(e corev1.EnvVar) bool {
			return e.Name == podNameEnvName && e.ValueFrom != nil && e.ValueFrom.FieldRef.FieldPath == "metadata.name"
		}) {
			t.Errorf("%s env = %+v, want POD_NAME", c.Name, c.Env)
		}
	}
}

// asyncSeedScriptCommand is seedScriptCommand for the async seed script,
// with the replica's archive directory moved to dir/repl.
func asyncSeedScriptCommand(t *testing.T, dir string) *exec.Cmd {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, "repl"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(replicaSeedScript(true), replicationDataMountPath, filepath.Join(dir, "repl"))
	return seedScriptCommand(t, dir, script)
}

// replicaConfFor renders the replication.conf the async seed script writes
// for databases, in that order, with the data and archive directories
// under dir.
func replicaConfFor(dir string, databases ...string) string {
	var b strings.Builder
	b.WriteString("# Generated by Kubebird: changes are overwritten.\n")
	for _, name := range databases {
		fmt.Fprintf(&b, "\ndatabase = %s\n{\n\tjournal_source_directory = %s\n}\n",
			filepath.Join(dir, "data", name), filepath.Join(dir, "repl", name))
	}
	return b.String()
}

func TestReplicaSeedScriptAsync(t *testing.T) {
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	repl := filepath.Join(dir, "repl")
	seed := filepath.Join(data, replicaSeedDirName)
	conf := filepath.Join(data, replicaReplicationConfFileName)

	// Left by an earlier replica of the same name: a.fdb's directory with
	// a marker and a segment, but no a.fdb file.
	stale := filepath.Join(repl, seedTestDatabase)
	if err := os.MkdirAll(stale, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(stale, replicaReceiveMarkerName), "")
	writeFile(t, filepath.Join(stale, asyncTestSegment), "old")

	out, done := startWaiting(t, asyncSeedScriptCommand(t, dir))
	if exists(stale) {
		t.Error("the stale directory of a database without a file was kept")
	}
	if err := os.MkdirAll(seed, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(seed, seedTestSecurity), "primary security")
	writeFile(t, filepath.Join(seed, seedTestDatabase), "primary a")
	writeFile(t, filepath.Join(seed, replicaSeedManifestName), seedTestSecurity+"\n"+seedTestDatabase+"\n")
	waitExit(t, done, out)

	// Installed databases receive segments, and replication.conf lists
	// them, whatever the operator knew when the pod started.
	for _, name := range []string{seedTestSecurity, seedTestDatabase} {
		if !exists(filepath.Join(repl, name, replicaReceiveMarkerName)) {
			t.Errorf("%s isn't marked as receiving segments", name)
		}
	}
	if got, want := readFile(t, conf), replicaConfFor(dir, seedTestDatabase, seedTestSecurity); got != want {
		t.Errorf("replication.conf =\n%s\nwant\n%s", got, want)
	}
	// Each install is recorded in the replica's log, so the errors about
	// the copies it replaced are ignored.
	installed := parseReplicaReplicationLog(asyncReplicaLogMissing + readFile(t, filepath.Join(data, replicationLogFileName)))
	if len(installed) != 0 {
		t.Errorf("errors before the install = %+v, want them ignored", installed)
	}

	// Seeded already: a segment waiting is kept, and a database file
	// found on the volume (seeded by a later seed's restart, say) gets its
	// directory and block.
	writeFile(t, filepath.Join(repl, seedTestDatabase, asyncTestSegment), "pending")
	writeFile(t, filepath.Join(data, "b.fdb"), "b")
	output, err := asyncSeedScriptCommand(t, dir).CombinedOutput()
	if err != nil || !strings.Contains(string(output), "already seeded") {
		t.Fatalf("restart of a seeded replica = %v: %s", err, output)
	}
	if !exists(filepath.Join(repl, seedTestDatabase, asyncTestSegment)) || !exists(filepath.Join(repl, "b.fdb")) {
		t.Error("a seeded replica's restart lost a pending segment or didn't create a new directory")
	}
	if got, want := readFile(t, conf), replicaConfFor(dir, seedTestDatabase, "b.fdb", seedTestSecurity); got != want {
		t.Errorf("replication.conf after a restart =\n%s\nwant\n%s", got, want)
	}
	if exists(conf + ".tmp") {
		t.Error("the temporary replication.conf was left behind")
	}
}

func TestReplicaDropScriptAsync(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "repl", seedTestDatabase)
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(source, replicaReceiveMarkerName), "")
	writeFile(t, filepath.Join(source, asyncTestSegment), "pending")
	// The database file is gone already: only the directory is emptied.
	out, err := exec.Command("sh", "-c", replicaDropScript, "sh",
		filepath.Join(dir, seedTestDatabase), "pw", source).CombinedOutput()
	if err != nil {
		t.Fatalf("drop script failed: %v: %s", err, out)
	}
	if entries, err := os.ReadDir(source); err != nil || len(entries) != 0 {
		t.Errorf("source directory = %v (err %v), want it kept and empty", entries, err)
	}
}

func TestReconcileReplicationPVC(t *testing.T) {
	ctx := context.Background()
	instance := asyncTestInstance(1)
	r := replicationTestReconciler(t, instance)
	key := client.ObjectKey{Name: testReplicationName, Namespace: instance.Namespace}

	if err := r.reconcileReplicationPVC(ctx, instance); err != nil {
		t.Fatal(err)
	}
	pvc := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, key, pvc); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(pvc.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}) ||
		pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "nfs" ||
		!pvc.Spec.Resources.Requests.Storage().Equal(resource.MustParse("5Gi")) {
		t.Errorf("replication PVC spec = %+v, want 5Gi ReadWriteMany of class nfs", pvc.Spec)
	}
	if len(pvc.OwnerReferences) != 0 {
		t.Errorf("replication PVC owner references = %+v, want none", pvc.OwnerReferences)
	}

	// Scaled to 0: deleted, and a second pass finds nothing to do.
	instance.Spec.Replicas = 0
	for range 2 {
		if err := r.reconcileReplicationPVC(ctx, instance); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Get(ctx, key, pvc); !apierrors.IsNotFound(err) {
		t.Errorf("replication PVC still there after scaling to 0 (err %v)", err)
	}

	// Sync mode never creates one.
	syncInstance := replicationTestInstance(1, streamingTestDatabaseA)
	if err := r.reconcileReplicationPVC(ctx, syncInstance); err != nil {
		t.Fatal(err)
	}
	if err := r.Get(ctx, key, pvc); !apierrors.IsNotFound(err) {
		t.Errorf("sync mode created the replication PVC (err %v)", err)
	}

	// The Instance's deletion releases it, and copes with it missing.
	instance.Spec.Replicas = 1
	if err := r.reconcileReplicationPVC(ctx, instance); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := r.releaseReplicationStorage(ctx, instance); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Get(ctx, key, pvc); !apierrors.IsNotFound(err) {
		t.Errorf("replication PVC still there after its release (err %v)", err)
	}
}

// dirNames returns the names in dir, hidden ones included, sorted.
func dirNames(t *testing.T, dir string) []string {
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
