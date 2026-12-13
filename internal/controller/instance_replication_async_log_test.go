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
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Entries of the primary's replication.log in async mode, as 4.0.3 writes
// them (the database being a.fdb): an archive command failing, then, once
// journal_segment_count segments wait, replication stopping.
const (
	asyncLogArchiveFailed = `
ep4 (primary) Sat Dec 12 23:58:18 2026
	Database: /var/lib/firebird/data/a.fdb
	ERROR: Unexpected result (256) while executing journal archive command

ep4 (primary) Sat Dec 12 23:58:24 2026
	Database: /var/lib/firebird/data/a.fdb
	WARNING: Out of available space in journal segments, waiting for archiving...
`
	asyncLogStopped = `
ep4 (primary) Sat Dec 12 23:58:24 2026
	Database: /var/lib/firebird/data/a.fdb
	ERROR: Out of available space in journal segments

ep4 (primary) Sat Dec 12 23:58:24 2026
	Database: /var/lib/firebird/data/a.fdb
	ERROR: Replication is stopped due to critical error(s)
`
	// asyncReplicaLogMissing is a replica's own entry (4.0.3 and 5.0.4) for a segment it
	// never got.
	asyncReplicaLogMissing = `
er4 (replica) Sat Dec 12 23:59:02 2026
	Database: /var/lib/firebird/data/a.fdb
	ERROR: Required segment 4 is missing
`
)

// asyncLogTestInstance is replicationLogTestInstance in async mode.
func asyncLogTestInstance() *kubebirdv1.Instance {
	instance := replicationLogTestInstance()
	instance.Spec.Replication = kubebirdv1.ReplicationSpec{
		Mode:  kubebirdv1.ReplicationModeAsync,
		Async: &kubebirdv1.AsyncReplicationSpec{},
	}
	return instance
}

// TestReconcileReplicationLogAsync checks archive command failures on the
// primary are ignored, and replication stopping fails every replica the
// database is sent to.
func TestReconcileReplicationLogAsync(t *testing.T) {
	ctx := context.Background()
	instance := asyncLogTestInstance()
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Replicas = instance.Status.Replication.Replicas[:1]
	env := replicationLogTestEnv(t, instance, seedTestPod(seedTestPrimaryPod, seedPodServing, true, ""), asyncLogArchiveFailed)
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[0].State; got != kubebirdv1.ReplicaStateStreaming {
		t.Fatalf("replica = %s after an archive command failure, want Streaming", got)
	}

	writeFile(t, filepath.Join(env.primary, replicationLogFileName), asyncLogArchiveFailed+asyncLogStopped)
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	replica := instance.Status.Replication.Replicas[0]
	if replica.State != kubebirdv1.ReplicaStateFailed ||
		!strings.Contains(replica.Message, "Missed the primary's changes to "+seedTestDatabase+": Out of available space") {
		t.Fatalf("replica = %+v, want Failed, missing a.fdb's changes", replica)
	}
}

func TestParseReplicaReplicationLog(t *testing.T) {
	seeded := func(name string) string { return fmt.Sprintf("\n%s %s\n\n", replicaLogSeededPrefix, name) }
	other := strings.ReplaceAll(asyncReplicaLogMissing, seedTestDatabase, "b.fdb")

	// An error about a.fdb before a.fdb's new copy is dropped; b.fdb's,
	// and a.fdb's after the copy, are kept.
	errs := parseReplicaReplicationLog(asyncReplicaLogMissing + other + seeded(seedTestDatabase) + asyncReplicaLogMissing)
	got := make([]string, 0, len(errs))
	for _, entry := range errs {
		got = append(got, entry.database+": "+entry.message)
	}
	want := []string{"b.fdb: Required segment 4 is missing", seedTestDatabase + ": Required segment 4 is missing"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("errors = %q, want %q", got, want)
	}
}

// TestReconcileReplicaLogs reads every serving replica's own log: an
// error fails a Streaming replica, a replica held in replica-seed isn't
// read, and an entry is only read once.
func TestReconcileReplicaLogs(t *testing.T) {
	ctx := context.Background()
	instance := asyncLogTestInstance()
	env := newSeedTestEnv(t, instance, []string{testReplica0, testReplica1},
		seedTestPod(testReplica0, seedPodServing, true, ""), seedTestPod(testReplica1, seedPodHeld, false, ""))
	for _, pod := range []string{testReplica0, testReplica1} {
		writeFile(t, filepath.Join(env.roots[pod], replicationLogFileName), asyncReplicaLogMissing)
	}

	if err := env.r.reconcileReplicaLogs(ctx, instance); err != nil {
		t.Fatal(err)
	}
	status := instance.Status.Replication
	if r0 := status.Replicas[0]; r0.State != kubebirdv1.ReplicaStateFailed ||
		!strings.Contains(r0.Message, "Couldn't apply the primary's changes to "+seedTestDatabase+": Required segment 4") ||
		r0.LogOffset != int64(len(asyncReplicaLogMissing)) {
		t.Fatalf("replica 0 = %+v, want Failed, its log read", r0)
	}
	if r1 := status.Replicas[1]; r1.State != kubebirdv1.ReplicaStateSeeding || r1.LogOffset != 0 {
		t.Fatalf("replica 1 = %+v, want its log unread while held", r1)
	}
	if got := env.commands("sh -c " + replicationLogReadScript); len(got) != 1 {
		t.Fatalf("reads = %q, want one, of the serving replica", got)
	}

	// Read already: Streaming again (reseeded), it stays so.
	status.Replicas[0].State = kubebirdv1.ReplicaStateStreaming
	if err := env.r.reconcileReplicaLogs(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if status.Replicas[0].State != kubebirdv1.ReplicaStateStreaming {
		t.Fatal("an entry already read failed the replica again")
	}

	// Sync mode reads no replica log.
	instance.Spec.Replication = kubebirdv1.ReplicationSpec{}
	if err := env.r.reconcileReplicaLogs(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := env.commands("sh -c " + replicationLogReadScript); len(got) != 2 {
		t.Fatalf("reads = %d, want 2 (none in sync mode)", len(got))
	}
}

// TestReplicationLogTrimScript keeps only the unread part of the log, in
// the same file (Firebird writes to it through a bind mount), dropping
// failing archive commands' entries when filtering.
func TestReplicationLogTrimScript(t *testing.T) {
	read := "\nep4 (primary) Sat Dec 12 23:58:00 2026\n\tDatabase: /var/lib/firebird/data/a.fdb\n\tERROR: already read\n"
	for mode, want := range map[string]string{
		"":       asyncLogArchiveFailed + asyncLogStopped,
		"filter": strings.TrimPrefix(asyncLogStopped, "\n") + "\n",
	} {
		file := filepath.Join(t.TempDir(), replicationLogFileName)
		writeFile(t, file, read+asyncLogArchiveFailed+asyncLogStopped)
		before, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command("sh", "-c", replicationLogTrimScript, "sh", file, strconv.Itoa(len(read)), mode).CombinedOutput()
		if err != nil {
			t.Fatalf("trim script (%q) failed: %v: %s", mode, err, out)
		}
		after, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(before, after) {
			t.Errorf("trim (%q) replaced the file", mode)
		}
		got := readFile(t, file)
		if mode == "filter" {
			// The kept entries are what counts: blank lines may differ.
			errs := parseReplicationLog(got)
			if len(errs) != 2 || strings.Contains(got, "journal archive command") || strings.Contains(got, "already read") {
				t.Errorf("filtered trim kept\n%s\nwant only the stop entries", got)
			}
			continue
		}
		if got != want {
			t.Errorf("trim kept\n%q\nwant\n%q", got, want)
		}
	}
}

// TestReconcileReplicationLogTrims trims the primary's log once it's past
// replicationLogTrimSize, then reads on from its start.
func TestReconcileReplicationLogTrims(t *testing.T) {
	defer func(size int64) { replicationLogTrimSize = size }(replicationLogTrimSize)
	replicationLogTrimSize = 64
	ctx := context.Background()
	instance := asyncLogTestInstance()
	instance.Status.Replication.Seed = nil
	instance.Status.Replication.Replicas = instance.Status.Replication.Replicas[:1]
	env := replicationLogTestEnv(t, instance, seedTestPod(seedTestPrimaryPod, seedPodServing, true, ""),
		asyncLogArchiveFailed+asyncLogStopped)
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[0].State; got != kubebirdv1.ReplicaStateFailed {
		t.Fatalf("replica = %s, want Failed before the trim", got)
	}
	file := filepath.Join(env.primary, replicationLogFileName)
	if got := readFile(t, file); got != "" || instance.Status.Replication.LogOffset != 0 {
		t.Fatalf("log after the trim = %q at offset %d, want empty at 0", got, instance.Status.Replication.LogOffset)
	}

	// What's appended next is read from the start.
	instance.Status.Replication.Replicas[0].State = kubebirdv1.ReplicaStateStreaming
	writeFile(t, file, asyncLogStopped)
	if err := env.r.reconcileReplicationLog(ctx, instance); err != nil {
		t.Fatal(err)
	}
	if got := instance.Status.Replication.Replicas[0].State; got != kubebirdv1.ReplicaStateFailed {
		t.Fatalf("replica = %s, want Failed from the entry written after the trim", got)
	}
}
