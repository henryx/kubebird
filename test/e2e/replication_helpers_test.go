//go:build e2e
// +build e2e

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
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/gomega"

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
func (r replicationInstance) podName() string { return string(r) + "-0" }

// sysdbaSecret returns the name of the generated SYSDBA Secret.
func (r replicationInstance) sysdbaSecret() string { return string(r) + "-user-sysdba" }

// replicationSecret returns the name of the Secret holding the primary's
// replication.conf.
func (r replicationInstance) replicationSecret() string { return string(r) + "-replication" }

// replicaSTS returns the name of the replicas' StatefulSet, which is also
// their headless Service's.
func (r replicationInstance) replicaSTS() string { return string(r) + "-replica" }

// roService returns the name of the replicas' read-only Service.
func (r replicationInstance) roService() string { return string(r) + "-ro" }

// roHost returns the host/port of the replicas' read-only Service.
func (r replicationInstance) roHost() string {
	return fmt.Sprintf("%s.%s.svc/3050", r.roService(), namespace)
}

// replicaPVC returns the data PVC of the n-th replica.
func (r replicationInstance) replicaPVC(n int) string {
	return fmt.Sprintf("data-%s-%d", r.replicaSTS(), n)
}

// replicaPodName returns the n-th replica's pod name.
func (r replicationInstance) replicaPodName(n int) string {
	return fmt.Sprintf("%s-%d", r.replicaSTS(), n)
}

// replicaHost returns the host/port the n-th replica is reached on,
// through the headless Service.
func (r replicationInstance) replicaHost(n int) string {
	return fmt.Sprintf("%s.%s.%s.svc/3050", r.replicaPodName(n), r.replicaSTS(), namespace)
}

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
