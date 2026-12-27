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
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Detecting a replica that missed the primary's changes
// (docs/design/replication-research.md, section 5). Confirmed against the
// 4.0.3 and 5.0.4 images: when the primary can't reach a sync replica (its
// name doesn't resolve, nothing listens, or it went away while attached),
// the commit still succeeds, replication of that database stops for the
// attachment, and the primary appends an entry to its replication.log
// (always at /opt/firebird/replication.log, replication.conf has no setting
// for it):
//
//	<host> (primary) Sat Dec  5 17:10:30 2026
//		Database: /var/lib/firebird/data/test.fdb
//		ERROR: Unable to complete network request to host "<replica host>".
//		Failed to establish a connection.
//
// entries being separated by an empty line. The next attachment
// replicates again, without what changed in between: the replica has a
// gap. A conflict applying a change (e.g. a row missing on the replica) is
// only a WARNING in the replica's own log, never an error on the primary.
//
// The log is kept on the primary's PVC (replicationLogFileName, mounted
// over /opt/firebird/replication.log), so an entry survives the pod
// restarting before the operator read it, and so it can be read from the
// primary's replica-seed init container as well as from its server.
const (
	// replicationLogFileName is the primary's replication.log on its data
	// PVC.
	replicationLogFileName = ".kubebird-replication.log"
	// replicationLogMountPath is where Firebird writes replication.log.
	replicationLogMountPath = "/opt/firebird/replication.log"

	// replicationLogReadLimit is the most bytes of the log one reconcile
	// reads.
	replicationLogReadLimit = 1 << 20

	// DefaultReplicationLogPollInterval is how often Reconcile runs while
	// the Instance has replicas, to read new entries of the log, unless
	// InstanceReconciler.ReplicationLogPollInterval says otherwise (the
	// manager's --replication-log-poll-interval flag).
	DefaultReplicationLogPollInterval = 30 * time.Second

	// replicationLogMessageLimit caps the log's error quoted in a
	// replica's status message.
	replicationLogMessageLimit = 200
)

// replicationLogPath is replicationLogFileName's path in the primary's pod.
var replicationLogPath = path.Join(primaryDataMountPath, replicationLogFileName)

// replicationLogInitScript creates the log on the primary's PVC before
// the server starts: a subPath mount of a missing file would be created as
// a directory.
func replicationLogInitScript() string {
	return fmt.Sprintf("touch %[1]s\nchown %[2]s %[1]s\nchmod 660 %[1]s\n", shellQuote(replicationLogPath), fileOwner)
}

// replicationLogTrimSize is the size past which the operator trims a
// replication.log it has read (trimReplicationLog). A var for tests.
var replicationLogTrimSize int64 = 16 << 20

// replicationLogTrimScript keeps only what's past byte $2 of the log $1
// (what the operator hasn't read yet), rewriting the file in place: it's
// bind-mounted into the firebird container, so replacing it would leave
// Firebird writing to the old file. With $3 set to "filter", entries of a
// failing archive command (async mode, see transientAsyncLogError) are
// dropped from what's kept. Lines Firebird appends during the rewrite are
// lost.
const replicationLogTrimScript = `set -e
tail -c +$(($2 + 1)) "$1" > "$1.trim"
if [ "$3" = filter ]; then
	awk 'BEGIN { RS = ""; ORS = "\n\n" } !/journal archive command/' "$1.trim" > "$1.trim2"
	mv -f "$1.trim2" "$1.trim"
fi
cat "$1.trim" > "$1"
rm -f "$1.trim"
`

// replicationLogReadScript prints "<offset> <size>" on its first line,
// then up to $3 bytes of the log $1 from offset $2, or from its start when
// the log is shorter than that (a fresh PVC).
const replicationLogReadScript = `if [ ! -f "$1" ]; then echo "0 0"; exit 0; fi
size=$(wc -c < "$1" | tr -d ' ')
off=$2
if [ "$size" -lt "$off" ]; then off=0; fi
echo "$off $size"
tail -c +$((off + 1)) "$1" | head -c "$3"
`

// replicationLogError is an error entry of the primary's replication.log.
type replicationLogError struct {
	// database is the file name of the database, empty when the entry has
	// none or it isn't in the primary's data directory.
	database string
	// host is the host the error names, if any.
	host string
	// message is the error, its lines joined.
	message string
}

// replicationLogHostPattern finds the host a network error names.
var replicationLogHostPattern = regexp.MustCompile(`host "([^"]+)"`)

// parseReplicationLog returns the error entries of a piece of the
// primary's replication.log, in order. Warnings are skipped.
func parseReplicationLog(text string) []replicationLogError {
	var errs []replicationLogError
	var database string
	var message []string
	flush := func() {
		if len(message) > 0 {
			entry := replicationLogError{database: database, message: strings.Join(message, " ")}
			if m := replicationLogHostPattern.FindStringSubmatch(entry.message); m != nil {
				entry.host = m[1]
			}
			errs = append(errs, entry)
		}
		database, message = "", nil
	}
	for line := range strings.SplitSeq(text, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case trimmed == "":
			flush()
		case strings.HasPrefix(trimmed, "Database:"):
			database = ""
			if dir, file := path.Split(strings.TrimSpace(strings.TrimPrefix(trimmed, "Database:"))); path.Clean(dir) == primaryDataMountPath {
				database = file
			}
		case strings.HasPrefix(trimmed, "ERROR:"):
			message = append(message, strings.TrimSpace(strings.TrimPrefix(trimmed, "ERROR:")))
		case strings.HasPrefix(trimmed, "WARNING:"):
			// A warning's own lines aren't an error's.
			if len(message) > 0 {
				flush()
			}
		case len(message) > 0 && strings.HasPrefix(line, "\t"):
			message = append(message, trimmed)
		}
	}
	flush()
	return errs
}

// replicasForLogError returns the names of the replicas an error of the
// primary's log is about: the replica whose host it names, none when it
// names another host (e.g. a replica scaled away), or every replica the
// primary sends the database to when it names no host.
func replicasForLogError(instance *kubebirdv1.Instance, entry replicationLogError) []string {
	status := instance.Status.Replication
	if entry.host != "" {
		for _, replica := range status.Replicas {
			// By its own name too: an entry may predate the proxy.
			for _, address := range []string{replicaProxyHost(instance, replica.Name), replicaHost(instance, replica.Name)} {
				host, _, _ := strings.Cut(address, "/")
				if entry.host == host || strings.HasPrefix(entry.host, host+"/") || strings.HasPrefix(entry.host, host+":") {
					return []string{replica.Name}
				}
			}
		}
		return nil
	}
	if entry.database == "" {
		return nil
	}
	return replicaTargets(instance)[entry.database]
}

// applyReplicationLogErrors records what the errors mean for the replicas
// they're about, reporting whether status changed:
//   - a Streaming replica missed changes: it's Failed, and the next seed
//     copies every database to it. It stays in replication.conf meanwhile
//     (its failedAt), so the seed restarts the primary only once, unless
//     its pod doesn't come back in time (see detachUnreachableReplicas);
//   - a Seeding one missed changes to the databases it already held, before
//     the primary stopped for the seed (the server isn't running during
//     the copy, so it logs nothing then): its seed copies every database.
//     The log is read before each step of a seed, so this happens before
//     the copy starts;
//   - a Pending or Failed one is seeded in full anyway.
func applyReplicationLogErrors(instance *kubebirdv1.Instance, errs []replicationLogError) bool {
	changed := false
	for _, entry := range errs {
		for _, name := range replicasForLogError(instance, entry) {
			missed := fmt.Sprintf("Missed the primary's changes to %s: %s", entry.database, entry.message)
			if markMissedChanges(instance, name, missed) {
				changed = true
			}
		}
	}
	return changed
}

// markMissedChanges records that the replica name missed changes, as
// applyReplicationLogErrors describes, with message as its status message,
// reporting whether status changed.
func markMissedChanges(instance *kubebirdv1.Instance, name, message string) bool {
	status := instance.Status.Replication
	i := slices.IndexFunc(status.Replicas, func(replica kubebirdv1.ReplicaStatus) bool { return replica.Name == name })
	if i < 0 {
		return false
	}
	replica := &status.Replicas[i]
	message = truncate(message, replicationLogMessageLimit)
	switch replica.State {
	case kubebirdv1.ReplicaStateStreaming:
	case kubebirdv1.ReplicaStateSeeding:
		if status.Seed == nil {
			return false
		}
		if !status.Seed.Released {
			j := slices.IndexFunc(status.Seed.Replicas, func(target kubebirdv1.ReplicaSeedTarget) bool { return target.Name == name })
			if j < 0 {
				return false
			}
			// Its whole data is replaced, as for a Failed replica.
			status.Seed.Replicas[j].Databases = replicatedDatabases(instance)
			replica.Databases = droppedReplicaDatabases(instance, replica.Databases)
			replica.Message = message
			return true
		}
		// Its copy is installed and the primary serves again: it missed
		// changes after the copy, as a streaming one. It holds the seed's
		// databases too, so replication.conf keeps listing them.
		if j := slices.IndexFunc(status.Seed.Replicas, func(target kubebirdv1.ReplicaSeedTarget) bool {
			return target.Name == name
		}); j >= 0 {
			for _, db := range status.Seed.Replicas[j].Databases {
				if !slices.Contains(replica.Databases, db) {
					replica.Databases = append(replica.Databases, db)
				}
			}
		}
	default:
		return false
	}
	replica.State = kubebirdv1.ReplicaStateFailed
	replica.Message = message
	replica.FailedAt = ptr.To(metav1.Now())
	instance.Status.Replicas = streamingReplicas(status.Replicas)
	return true
}

// truncate cuts s to at most n bytes, marking the cut.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-3] + "..."
}

// reconcileReplicationLog reads the new entries of the primary's
// replication.log, from its server or from its replica-seed init container
// (the log is on the PVC both mount), and marks the replicas they name as
// having missed changes (applyReplicationLogErrors), recording how far it
// read in status.replication.logOffset. While the primary is in neither
// state, the log is read later: the server doesn't run, so nothing is
// added to it meanwhile. With more than replicationLogReadLimit bytes
// left, it reads on before anything else happens. A line still being
// written is read again next time.
func (r *InstanceReconciler) reconcileReplicationLog(ctx context.Context, instance *kubebirdv1.Instance) error {
	status := instance.Status.Replication
	pod, err := r.getPod(ctx, instance, firebirdPodName(instance))
	if err != nil {
		return err
	}
	var container string
	switch {
	case podReady(pod):
		container = containerName
	case seedPodStateOf(pod) == seedPodHeld:
		container = replicaSeedContainerName
	default:
		return nil
	}
	text, next, size, more, err := r.readReplicationLog(ctx, pod, container, status.LogOffset)
	if err != nil {
		return fmt.Errorf("failed to read the primary's replication.log: %w", err)
	}
	if size >= replicationLogTrimSize {
		if err := r.trimReplicationLog(ctx, pod, container, next, asyncReplication(instance)); err != nil {
			return fmt.Errorf("failed to trim the primary's replication.log: %w", err)
		}
		next = 0
	}

	errs := parseReplicationLog(text)
	if asyncReplication(instance) {
		errs = slices.DeleteFunc(errs, transientAsyncLogError)
	}
	changed := applyReplicationLogErrors(instance, errs)
	if !changed && next == status.LogOffset {
		return nil
	}
	status.LogOffset = next
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the primary's replication.log errors: %w", err)
	}
	if changed {
		logf.FromContext(ctx).Info("Found replicas that missed the primary's changes in its replication.log",
			"errors", len(errs))
	}
	if more {
		return waiting("Reading the primary's replication.log")
	}
	return nil
}

// readReplicationLog reads, in pod's container, the replication.log kept
// at replicationLogPath from offset, returning its whole lines, the offset
// to read from next time, the log's size, and whether more is left past
// replicationLogReadLimit. A line still being written is read again next
// time, and so is an entry cut by the limit, so its error is never parsed
// without its database.
func (r *InstanceReconciler) readReplicationLog(ctx context.Context, pod *corev1.Pod, container string,
	offset int64) (text string, next, size int64, more bool, err error) {
	out, err := r.execScript(ctx, pod.Namespace, pod.Name, container, replicationLogReadScript,
		replicationLogPath, strconv.FormatInt(offset, 10), strconv.Itoa(replicationLogReadLimit))
	if err != nil {
		return "", 0, 0, false, err
	}
	offset, size, text, err = parseReplicationLogRead(out)
	if err != nil {
		return "", 0, 0, false, err
	}
	more = offset+int64(len(text)) < size && len(text) == replicationLogReadLimit
	if end := strings.LastIndex(text, "\n\n"); more && end >= 0 {
		text = text[:end+2]
	} else if end := strings.LastIndexByte(text, '\n'); end >= 0 || len(text) < replicationLogReadLimit {
		text = text[:end+1]
	}
	return text, offset + int64(len(text)), size, more, nil
}

// trimReplicationLog keeps only what's past byte read of the
// replication.log kept at replicationLogPath, in pod's container, dropping
// failing archive commands' entries from it when filter is set (see
// replicationLogTrimScript): the caller reads on from offset 0.
func (r *InstanceReconciler) trimReplicationLog(ctx context.Context, pod *corev1.Pod, container string,
	read int64, filter bool) error {
	mode := ""
	if filter {
		mode = "filter"
	}
	if _, err := r.execScript(ctx, pod.Namespace, pod.Name, container, replicationLogTrimScript,
		replicationLogPath, strconv.FormatInt(read, 10), mode); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Trimmed replication.log", "pod", pod.Name, "read", read)
	return nil
}

// parseReplicationLogRead splits replicationLogReadScript's output.
func parseReplicationLogRead(out string) (offset, size int64, text string, err error) {
	header, text, _ := strings.Cut(out, "\n")
	fields := strings.Fields(header)
	if len(fields) != 2 {
		return 0, 0, "", fmt.Errorf("unexpected replication.log read header %q", header)
	}
	if offset, err = strconv.ParseInt(fields[0], 10, 64); err == nil {
		size, err = strconv.ParseInt(fields[1], 10, 64)
	}
	if err != nil {
		return 0, 0, "", fmt.Errorf("unexpected replication.log read header %q: %w", header, err)
	}
	return offset, size, text, nil
}

// fenceFailedReplicas removes the seeded marker from every Failed replica
// whose pod is ready, so its readiness probe fails and the read-only
// Service stops routing to it: it may lack the primary's latest changes.
// Its next seed copies every database anyway (see replicaSeedDatabases).
func (r *InstanceReconciler) fenceFailedReplicas(ctx context.Context, instance *kubebirdv1.Instance) error {
	for _, replica := range instance.Status.Replication.Replicas {
		if replica.State != kubebirdv1.ReplicaStateFailed {
			continue
		}
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		if !podReady(pod) {
			continue
		}
		if err := r.fenceReplica(ctx, pod); err != nil {
			return err
		}
	}
	return nil
}

// fenceReplica removes the seeded marker from a ready replica pod, so its
// readiness probe fails and the read-only Service stops routing to it.
func (r *InstanceReconciler) fenceReplica(ctx context.Context, pod *corev1.Pod) error {
	if _, err := r.execScript(ctx, pod.Namespace, pod.Name, containerName, `rm -f "$1"`, replicaSeededMarker); err != nil {
		return fmt.Errorf("failed to take failed replica %s out of the read-only Service: %w", pod.Name, err)
	}
	logf.FromContext(ctx).Info("Took a failed replica out of the read-only Service", "pod", pod.Name)
	return nil
}

// replicaRejoinTimeout is how long the primary's replication.conf keeps
// listing a replica that missed its changes (ReplicaStatus.FailedAt) while
// the replica's server isn't back: each fresh attachment of a database on
// the primary meanwhile tries to reach it, up to ~5s when its name doesn't
// resolve (confirmed against 4.0.3 and 5.0.4), and logs an error.
const replicaRejoinTimeout = 3 * time.Minute

// replicaServerRunning reports whether pod's firebird container is
// running, or the pod is held in its replica-seed init container, about to
// be seeded.
func replicaServerRunning(pod *corev1.Pod) bool {
	switch seedPodStateOf(pod) {
	case seedPodHeld:
		return true
	case seedPodServing:
		for _, s := range pod.Status.ContainerStatuses {
			if s.Name == containerName {
				return s.State.Running != nil
			}
		}
	}
	return false
}

// detachUnreachableReplicas leaves out of the primary's replication.conf
// (restarting the primary) every replica that missed the primary's changes
// more than replicaRejoinTimeout ago and whose server still isn't back,
// clearing its failedAt. Until then, a Failed replica stays listed, so the
// seed that follows (once its pod is back) changes only the primary's hold,
// restarting it once rather than twice.
func (r *InstanceReconciler) detachUnreachableReplicas(ctx context.Context, instance *kubebirdv1.Instance) error {
	changed := false
	for i := range instance.Status.Replication.Replicas {
		replica := &instance.Status.Replication.Replicas[i]
		if replica.State != kubebirdv1.ReplicaStateFailed || replica.FailedAt == nil ||
			time.Since(replica.FailedAt.Time) < replicaRejoinTimeout {
			continue
		}
		pod, err := r.getPod(ctx, instance, replica.Name)
		if err != nil {
			return err
		}
		if replicaServerRunning(pod) {
			continue
		}
		replica.FailedAt = nil
		changed = true
		logf.FromContext(ctx).Info("Left an unreachable replica out of the primary's replication.conf",
			"pod", replica.Name, "timeout", replicaRejoinTimeout)
	}
	if !changed {
		return nil
	}
	return r.Status().Update(ctx, instance)
}

// replicationLogPoll is how soon Reconcile runs again after a successful
// reconcile: while the Instance has replicas, it runs again after
// r.ReplicationLogPollInterval (DefaultReplicationLogPollInterval when
// unset), since nothing else signals a new entry in the primary's
// replication.log.
func (r *InstanceReconciler) replicationLogPoll(instance *kubebirdv1.Instance) time.Duration {
	if !replicationEnabled(instance) {
		return 0
	}
	if r.ReplicationLogPollInterval > 0 {
		return r.ReplicationLogPollInterval
	}
	return DefaultReplicationLogPollInterval
}
