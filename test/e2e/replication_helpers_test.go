//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/internal/fence"
	"github.com/henryx/kubebird/test/utils"
)

// replicationFirebirdVersion is firebirdVersion when it has replication
// (Firebird 4.0 and later), else 4.0.3.
var replicationFirebirdVersion = func() string {
	if major, _, _ := strings.Cut(firebirdVersion, "."); major != "3" {
		return firebirdVersion
	}
	return "4.0.3"
}()

// replicationInstance is the name of an Instance with replicas, shared by
// the sync and async replication specs. Its database is
// replicationDatabase.
type replicationInstance string

// podName returns the primary's pod name.
func (r replicationInstance) podName() string { return string(r) + "-0-0" }

// sysdbaSecret returns the name of the generated SYSDBA Secret.
func (r replicationInstance) sysdbaSecret() string { return string(r) + "-user-sysdba" }

// replicationSecret returns the name of the Secret holding the primary's
// replication.conf.
func (r replicationInstance) replicationSecret() string { return string(r) + "-replication" }

// replicaMember returns the name of the n-th replica's member StatefulSet:
// the primary is member 0, the replicas follow.
func (r replicationInstance) replicaMember(n int) string { return fmt.Sprintf("%s-%d", r, n+1) }

// membersService returns the name of the members' headless Service.
func (r replicationInstance) membersService() string { return string(r) + "-members" }

// replicaAliases returns the name of the replicas' databases.conf ConfigMap.
func (r replicationInstance) replicaAliases() string { return string(r) + "-replica-aliases" }

// roService returns the name of the replicas' read-only Service.
func (r replicationInstance) roService() string { return string(r) + "-ro" }

// roHost returns the host/port of the replicas' read-only Service.
func (r replicationInstance) roHost() string {
	return fmt.Sprintf("%s.%s.svc/3050", r.roService(), namespace)
}

// replicaPVC returns the data PVC of the n-th replica.
func (r replicationInstance) replicaPVC(n int) string { return r.replicaMember(n) + "-data" }

// replicaShadowPVC returns the shadow PVC of the n-th replica.
func (r replicationInstance) replicaShadowPVC(n int) string { return r.replicaMember(n) + "-shadow" }

// replicaPodName returns the n-th replica's pod name.
func (r replicationInstance) replicaPodName(n int) string { return r.replicaMember(n) + "-0" }

// replicaHost returns the host/port the n-th replica is reached on,
// through the members' headless Service.
func (r replicationInstance) replicaHost(n int) string {
	return fmt.Sprintf("%s.%s.%s.svc/3050", r.replicaPodName(n), r.membersService(), namespace)
}

// proxyAddress returns the address the primary's replication.conf, and so
// its replication.log, names the n-th replica by in sync mode.
func (r replicationInstance) proxyAddress(n int) string { return fence.ProxyAddress(n + 1) }

// jsonPath returns a JSONPath of the Instance.
func (r replicationInstance) jsonPath(g Gomega, jsonPath string) string {
	cmd := exec.Command("kubectl", "get", "instance", string(r), "-n", namespace, "-o", "jsonpath="+jsonPath)
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// runSQL runs sql with isql in the primary's pod as user, connected to
// target ("<host>/<port>:<path>", or "localhost:<path>" for the primary
// itself), returning its output and error.
func (r replicationInstance) runSQL(g Gomega, user, secretName, target, sql string) (string, error) {
	password, err := getSecretField(secretName, "password")
	g.Expect(err).NotTo(HaveOccurred())
	cmd := exec.Command("kubectl", "exec", "-i", r.podName(), "-n", namespace, "-c", firebirdContainer,
		"--", "isql", "-q", "-user", user, "-password", password, target)
	cmd.Stdin = strings.NewReader("SET BAIL ON;\nSET LIST ON;\n" + sql + "\nQUIT;\n")
	return utils.Run(cmd)
}

// sql runs sql as SYSDBA against database on host (see runSQL), which must
// succeed.
func (r replicationInstance) sql(g Gomega, host, database, sql string) string {
	output, err := r.runSQL(g, "SYSDBA", r.sysdbaSecret(), host+":"+replicationDataPath+database, sql)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// podField returns a JSONPath of the primary's pod.
func (r replicationInstance) podField(g Gomega, jsonPath string) string {
	cmd := exec.Command("kubectl", "get", "pod", r.podName(), "-n", namespace, "-o", "jsonpath="+jsonPath)
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// expectStreaming checks every replica streams the given databases (the
// security database included), and is ready.
func (r replicationInstance) expectStreaming(g Gomega, replicas int, databases ...string) {
	g.Expect(r.jsonPath(g, "{.status.error}")).To(BeEmpty())
	g.Expect(r.jsonPath(g, "{.status.replicas}")).To(Equal(strconv.Itoa(replicas)))
	g.Expect(r.jsonPath(g, "{.status.replication.seed}")).To(BeEmpty())
	states := strings.Fields(r.jsonPath(g, "{.status.replication.replicas[*].state}"))
	g.Expect(states).To(HaveLen(replicas))
	for n := range replicas {
		g.Expect(states[n]).To(Equal("Streaming"), "replica %d", n)
		g.Expect(strings.Fields(r.jsonPath(g,
			fmt.Sprintf("{.status.replication.replicas[%d].databases[*]}", n)))).To(ConsistOf(databases))
		cmd := exec.Command("kubectl", "get", "pod", r.replicaPodName(n), "-n", namespace,
			"-o", "jsonpath={.status.containerStatuses[0].ready}")
		output, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(output).To(Equal("true"), "replica %d ready", n)
	}
}

// waitForPrimaryServing waits for the primary to answer queries again: a
// seed restarts it, and the replicas are reported streaming once its pod is
// ready, which its TCP readiness probe may report a moment before isql
// gets an answer.
func (r replicationInstance) waitForPrimaryServing() {
	Eventually(func(g Gomega) {
		g.Expect(r.sql(g, "localhost", replicationDatabase, "SELECT 1 AS UP FROM RDB$DATABASE;")).
			To(MatchRegexp(`UP\s+1`))
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

// replicationLog returns the replication.log kept on the primary's PVC.
func (r replicationInstance) replicationLog(g Gomega) string {
	output, err := utils.Run(exec.Command("kubectl", "exec", r.podName(), "-n", namespace, "-c", firebirdContainer,
		"--", "cat", replicationDataPath+".kubebird-replication.log"))
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// replicationLogErrors counts the errors of a piece of the primary's
// replication.log naming host, and those naming no host at all.
func replicationLogErrors(log, host string) (named, unnamed int) {
	for entry := range strings.SplitSeq(log, "\n\n") {
		switch {
		case !strings.Contains(entry, "ERROR:"):
		case strings.Contains(entry, `host "`+host+`"`):
			named++
		case !strings.Contains(entry, `host "`):
			unnamed++
		}
	}
	return named, unnamed
}

// expectSameMarkers checks every replica holds exactly the primary's MARKER
// rows, the given IDs among them.
func (r replicationInstance) expectSameMarkers(replicas int, ids ...int) {
	const query = "SELECT ID FROM MARKER ORDER BY ID;"
	rows := r.sql(Default, "localhost", replicationDatabase, query)
	for _, id := range ids {
		Expect(rows).To(MatchRegexp(`ID\s+%d\b`, id))
	}
	Eventually(func(g Gomega) {
		for n := range replicas {
			g.Expect(r.sql(g, r.replicaHost(n), replicationDatabase, query)).To(Equal(rows), "replica %d", n)
		}
	}, time.Minute, 2*time.Second).Should(Succeed())
}

// silencePod drops on the Kind node everything sent to pod from other pods,
// as if its node was lost: nothing answers, nothing is refused. The
// kubelet still reaches it, so its probes pass. It returns a function
// undoing it, to run with defer in the spec; running it twice is harmless.
func silencePod(pod string) func() {
	By("silencing " + pod)
	ip, err := utils.Run(exec.Command("kubectl", "get", "pod", pod, "-n", namespace, "-o", "jsonpath={.status.podIP}"))
	ExpectWithOffset(1, err).NotTo(HaveOccurred())
	ExpectWithOffset(1, ip).NotTo(BeEmpty())
	return addKindNodeRule([]string{"FORWARD", "-d", ip, "-j", "DROP",
		"-m", "comment", "--comment", "kubebird-e2e-silent-pod"})
}

// replicaHasFile reports whether the n-th replica holds a file in its data
// directory.
func (r replicationInstance) replicaHasFile(n int, name string) bool {
	cmd := exec.Command("kubectl", "exec", r.replicaPodName(n), "-n", namespace, "-c", firebirdContainer,
		"--", "test", "-f", replicationDataPath+name)
	_, err := utils.Run(cmd)
	return err == nil
}

// otherPatchRelease returns another release of version's major version the
// version change specs move to and back from, or "" when there's none.
func otherPatchRelease(version string) string {
	const (
		v403, v405 = "4.0.3", "4.0.5"
		v503, v504 = "5.0.3", "5.0.4"
	)
	return map[string]string{v403: v405, v405: v403, v504: v503, v503: v504}[version]
}

// compareVersions compares two dot-separated versions of the same length.
func compareVersions(a, b string) int {
	pa, pb := strings.Split(a, "."), strings.Split(b, ".")
	for i := range min(len(pa), len(pb)) {
		x, _ := strconv.Atoi(pa[i])
		y, _ := strconv.Atoi(pb[i])
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
	}
	return 0
}

// primaryRevision returns the newest revision number of the primary's
// StatefulSet: every change to its pod template adds one, and so restarts
// the primary.
func (r replicationInstance) primaryRevision() int {
	cmd := exec.Command("kubectl", "get", "controllerrevisions", "-n", namespace,
		"-l", "kubebird.github.io/instance="+string(r)+",app.kubernetes.io/component=firebird",
		"-o", "jsonpath={.items[*].revision}")
	output, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
	newest := 0
	for field := range strings.FieldsSeq(output) {
		n, err := strconv.Atoi(field)
		Expect(err).NotTo(HaveOccurred())
		newest = max(newest, n)
	}
	return newest
}

// podVersionLabel returns pod's kubebird.github.io/firebird-version label,
// the version its server reported, empty when unlabelled or missing.
func podVersionLabel(g Gomega, pod string) string {
	cmd := exec.Command("kubectl", "get", "pod", pod, "-n", namespace, "--ignore-not-found",
		"-o", `jsonpath={.metadata.labels.kubebird\.github\.io/firebird-version}`)
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// podVersion returns the Firebird version pod's firebird container runs,
// the tag of its image, or "" when the pod doesn't exist.
func podVersion(g Gomega, pod string) string {
	cmd := exec.Command("kubectl", "get", "pod", pod, "-n", namespace, "--ignore-not-found",
		"-o", fmt.Sprintf(`jsonpath={.spec.containers[?(@.name=="%s")].image}`, firebirdContainer))
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	_, tag, _ := strings.Cut(output, ":")
	return tag
}

// restartReader reads through "<name>-ro" in the background during a sync
// rollout's Restarting stage, the only stage when every replica restarts
// while the primary is held, so reads have nowhere else to go. The stage
// lasts a few seconds (two replicas restarted in about 7s on Kind), too
// short to sample from a poll running a dozen kubectl calls, so it's
// watched every 200ms, and reads are retried, each one bounded, for as long
// as it lasts. A read counts only when the stage was Restarting both just
// before it started and just after it ended.
//
// The reads run from a client pod of their own (startReaderPod): the
// primary's replica-seed init container, used until 2026-12-18, exits as
// soon as the primary is released, killing a read still running in it
// (exit 137), and a replica's own pod is the one being restarted.
//
// Every stage check and read is recorded, and the timeline is written to
// the spec's output when the reader stops (see timeline).
type restartReader struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	served bool
	events []readerEvent
	// stopped is set once stop has written the timeline.
	stopped bool
}

// readerEvent is a stage check or a read of a restartReader.
type readerEvent struct {
	start, end time.Time
	// read is true for a read, false for a stage check.
	read bool
	// result is the stage a check returned, or "ok" for a read served.
	result string
	err    error
}

const (
	// restartReaderPollInterval is how often restartReader checks the stage.
	restartReaderPollInterval = 200 * time.Millisecond
	// restartReaderSlowCheck is how long a stage check may take before the
	// timeline lists it on its own.
	restartReaderSlowCheck = time.Second
	// restartReaderReadTimeout is how many seconds a read may take before
	// it's killed (see readThroughRO).
	restartReaderReadTimeout = "2"
	// restartReaderStage is the rollout stage reads must be served in.
	restartReaderStage = "Restarting"
)

// readerPodName returns the name of the client pod restartReader reads
// from.
func (r replicationInstance) readerPodName() string { return string(r) + "-ro-client" }

// startReaderPod starts the client pod restartReader reads from, on the
// Firebird image the replicas started on, and waits for it to be ready.
// It's deleted when the spec ends.
func (r replicationInstance) startReaderPod() {
	pod := r.readerPodName()
	cmd := exec.Command("kubectl", "run", pod, "-n", namespace, "--restart=Never",
		"--image=firebirdsql/firebird:"+replicationFirebirdVersion, "--command", "--", "sleep", "infinity")
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func() {
		cmd := exec.Command("kubectl", "delete", "pod", pod, "-n", namespace, "--ignore-not-found", "--wait=false")
		_, _ = utils.Run(cmd)
	})
	cmd = exec.Command("kubectl", "wait", "pod", pod, "-n", namespace, "--for=condition=Ready", "--timeout=3m")
	_, err = utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
}

// startRestartReader starts a restartReader authenticating as SYSDBA with
// password, reading from the pod startReaderPod started. Stop it with
// stop.
func (r replicationInstance) startRestartReader(password string) *restartReader {
	ctx, cancel := context.WithCancel(context.Background())
	reader := &restartReader{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer GinkgoRecover()
		defer close(reader.done)
		for ctx.Err() == nil {
			if stage := reader.checkStage(ctx, r); stage == restartReaderStage && !reader.hasServed() {
				start := time.Now()
				err := r.readThroughRO(ctx, password)
				reader.record(readerEvent{start: start, end: time.Now(), read: true, result: "ok", err: err})
				if err == nil && reader.checkStage(ctx, r) == restartReaderStage {
					reader.mu.Lock()
					reader.served = true
					reader.mu.Unlock()
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(restartReaderPollInterval):
			}
		}
	}()
	return reader
}

// checkStage returns status.replication.rollout.stage, empty when it can't
// be read, recording the check. Not through utils.Run, which would log
// every poll.
func (reader *restartReader) checkStage(ctx context.Context, r replicationInstance) string {
	start := time.Now()
	checkCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	output, err := exec.CommandContext(checkCtx, "kubectl", "get", "instance", string(r), "-n", namespace,
		"-o", "jsonpath={.status.replication.rollout.stage}").Output()
	stage := strings.TrimSpace(string(output))
	if err != nil {
		stage = ""
		if ctx.Err() != nil {
			return "" // stopped: not worth recording
		}
	}
	reader.record(readerEvent{start: start, end: time.Now(), result: stage, err: err})
	return stage
}

// readThroughRO counts MARKER's rows through "<name>-ro" with isql, run in
// the client pod. A connection to a replica that just went away gets no
// answer, and isql ignores SIGTERM while connecting (it only gave up after
// 135s under "timeout 3", on the 4.0.3 and 5.0.4 images), so timeout kills
// it outright, after restartReaderReadTimeout: a read normally takes about
// 200ms, kubectl exec included, and the stage only a few seconds, so a
// read that hangs must leave time to try again.
func (r replicationInstance) readThroughRO(ctx context.Context, password string) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "kubectl", "exec", "-i", r.readerPodName(), "-n", namespace,
		"--", "timeout", "-s", "KILL", restartReaderReadTimeout, "isql", "-q", "-user", "SYSDBA", "-password", password,
		r.roHost()+":"+replicationDataPath+replicationDatabase)
	cmd.Stdin = strings.NewReader("SET BAIL ON;\nSELECT COUNT(*) FROM MARKER;\nQUIT;\n")
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}

func (reader *restartReader) hasServed() bool {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return reader.served
}

func (reader *restartReader) record(event readerEvent) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	reader.events = append(reader.events, event)
}

// stop stops the reader, writes its timeline to the spec's output (the
// first time only: the spec's DeferCleanup calls it again), and returns
// whether a read was served during the stage, how many were attempted, and
// the failed ones.
func (reader *restartReader) stop() (served bool, attempts int, failures []string) {
	reader.cancel()
	<-reader.done
	reader.mu.Lock()
	defer reader.mu.Unlock()
	for _, e := range reader.events {
		if !e.read {
			continue
		}
		attempts++
		if e.err != nil {
			failures = append(failures, readerTime(e.start)+" "+e.err.Error())
		}
	}
	if !reader.stopped {
		reader.stopped = true
		_, _ = fmt.Fprintf(GinkgoWriter, "restart reader timeline:\n%s", timeline(reader.events))
	}
	return reader.served, attempts, failures
}

// timeline renders a restartReader's events, one per line: consecutive
// stage checks returning the same stage are merged into one line with
// their count, while a failed check, a slow one (restartReaderSlowCheck)
// and every read get a line of their own, with how long they took.
func timeline(events []readerEvent) string {
	var b strings.Builder
	var run []readerEvent
	flush := func() {
		if len(run) == 0 {
			return
		}
		stage := run[0].result
		if stage == "" {
			stage = "(no rollout)"
		}
		fmt.Fprintf(&b, "  %s-%s stage %s (%d checks)\n", readerTime(run[0].start), readerTime(run[len(run)-1].end),
			stage, len(run))
		run = nil
	}
	for _, e := range events {
		took := e.end.Sub(e.start).Round(time.Millisecond)
		switch {
		case e.read:
			flush()
			result := e.result
			if e.err != nil {
				result = "failed: " + e.err.Error()
			}
			fmt.Fprintf(&b, "  %s read through -ro, %s: %s\n", readerTime(e.start), took, result)
		case e.err != nil || took >= restartReaderSlowCheck:
			flush()
			result := "stage " + e.result
			if e.err != nil {
				result = "failed: " + e.err.Error()
			}
			fmt.Fprintf(&b, "  %s stage check, %s: %s\n", readerTime(e.start), took, result)
		default:
			if len(run) > 0 && run[0].result != e.result {
				flush()
			}
			run = append(run, e)
		}
	}
	flush()
	return b.String()
}

// readerTime formats t like the controller's own log, in UTC to the
// millisecond.
func readerTime(t time.Time) string { return t.UTC().Format("15:04:05.000") }

// expectReplicaShadow checks the n-th replica carries a shadow of its own of
// database, which has shadow: true: listed in RDB$FILES, read through the
// replica's server, and its file on the replica's own shadow PVC, mounted
// at the primary's shadow path.
func (r replicationInstance) expectReplicaShadow(n int, database string) {
	By(fmt.Sprintf("giving replica %s a shadow of its own of %s", r.replicaPodName(n), database))
	shadowPath := "/var/lib/firebird/shadow/" + database
	Eventually(func(g Gomega) {
		output := r.sql(g, r.replicaHost(n), database,
			"SELECT TRIM(RDB$FILE_NAME) AS SHADOW_FILE FROM RDB$FILES WHERE RDB$SHADOW_NUMBER = 1;")
		g.Expect(output).To(ContainSubstring(shadowPath))
		cmd := exec.Command("kubectl", "exec", r.replicaPodName(n), "-n", namespace, "-c", firebirdContainer,
			"--", "test", "-s", shadowPath)
		_, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred(), "the replica's shadow file is missing or empty")
		cmd = exec.Command("kubectl", "get", "pod", r.replicaPodName(n), "-n", namespace,
			"-o", "jsonpath={.spec.volumes[?(@.name=='shadow')].persistentVolumeClaim.claimName}")
		output, err = utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(output).To(Equal(r.replicaShadowPVC(n)))
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}
