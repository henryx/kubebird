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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

const (
	replicationInstanceName = "e2e-replication"
	replicationPodName      = replicationInstanceName + "-0"
	replicationSecret       = replicationInstanceName + "-replication"
	replicationSysdbaSecret = replicationInstanceName + "-user-sysdba"
	replicationPrimaryPVC   = replicationInstanceName + "-primary"
	replicationBackupPVC    = replicationInstanceName + "-backup"
	// replicationUpgradeVersion is the version a 4.x Instance is upgraded to.
	replicationUpgradeVersion = "5.0.4"
	replicationDatabase       = "repl.fdb"
	replicationAddedDB        = "added.fdb"
	replicationReader         = "reader"
	replicationReaderSecret   = replicationInstanceName + "-user-" + replicationReader
	replicationReplicaSTS     = replicationInstanceName + "-replica"
	replicationROService      = replicationInstanceName + "-ro"
	replicationDataPath       = "/var/lib/firebird/data/"
	replicationSeedTimeout    = 8 * time.Minute
)

// replicaPVC returns the data PVC of the n-th replica.
func replicaPVC(n int) string {
	return fmt.Sprintf("data-%s-%d", replicationReplicaSTS, n)
}

// replicaPodName returns the n-th replica's pod name.
func replicaPodName(n int) string {
	return fmt.Sprintf("%s-%d", replicationReplicaSTS, n)
}

// replicaHost returns the host/port the n-th replica is reached on, through
// the headless Service.
func replicaHost(n int) string {
	return fmt.Sprintf("%s.%s.%s.svc/3050", replicaPodName(n), replicationReplicaSTS, namespace)
}

// replicationROHost is the host/port of the replicas' read-only Service.
var replicationROHost = fmt.Sprintf("%s.%s.svc/3050", replicationROService, namespace)

// replicationFirebirdVersion is firebirdVersion when it has replication
// (Firebird 4.0 and later), else 4.0.3.
var replicationFirebirdVersion = func() string {
	if major, _, _ := strings.Cut(firebirdVersion, "."); major != "3" {
		return firebirdVersion
	}
	return "4.0.3"
}()

// replicationJSONPath returns a JSONPath of the e2e-replication Instance.
func replicationJSONPath(g Gomega, jsonPath string) string {
	cmd := exec.Command("kubectl", "get", "instance", replicationInstanceName, "-n", namespace,
		"-o", "jsonpath="+jsonPath)
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// replicationRunSQL runs sql with isql in the primary's pod as user,
// connected to target ("<host>/<port>:<path>", or "localhost:<path>" for
// the primary itself), returning its output and error.
func replicationRunSQL(g Gomega, user, secretName, target, sql string) (string, error) {
	password, err := getSecretField(secretName, "password")
	g.Expect(err).NotTo(HaveOccurred())
	cmd := exec.Command("kubectl", "exec", "-i", replicationPodName, "-n", namespace, "-c", firebirdContainer,
		"--", "isql", "-q", "-user", user, "-password", password, target)
	cmd.Stdin = strings.NewReader("SET BAIL ON;\nSET LIST ON;\n" + sql + "\nQUIT;\n")
	return utils.Run(cmd)
}

// replicationSQL runs sql as SYSDBA against database on target (see
// replicationRunSQL), which must succeed.
func replicationSQL(g Gomega, host, database, sql string) string {
	output, err := replicationRunSQL(g, "SYSDBA", replicationSysdbaSecret, host+":"+replicationDataPath+database, sql)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// replicationPodField returns a JSONPath of the Instance's Firebird pod.
func replicationPodField(g Gomega, jsonPath string) string {
	cmd := exec.Command("kubectl", "get", "pod", replicationPodName, "-n", namespace, "-o", "jsonpath="+jsonPath)
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	return output
}

// expectReplicasStreaming checks every replica streams the given
// databases (the security database included), and is ready.
func expectReplicasStreaming(g Gomega, replicas int, databases ...string) {
	g.Expect(replicationJSONPath(g, "{.status.error}")).To(BeEmpty())
	g.Expect(replicationJSONPath(g, "{.status.replicas}")).To(Equal(strconv.Itoa(replicas)))
	g.Expect(replicationJSONPath(g, "{.status.replication.seed}")).To(BeEmpty())
	states := strings.Fields(replicationJSONPath(g, "{.status.replication.replicas[*].state}"))
	g.Expect(states).To(HaveLen(replicas))
	for n := range replicas {
		g.Expect(states[n]).To(Equal("Streaming"), "replica %d", n)
		g.Expect(strings.Fields(replicationJSONPath(g,
			fmt.Sprintf("{.status.replication.replicas[%d].databases[*]}", n)))).To(ConsistOf(databases))
		cmd := exec.Command("kubectl", "get", "pod", replicaPodName(n), "-n", namespace,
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
func waitForPrimaryServing() {
	Eventually(func(g Gomega) {
		g.Expect(replicationSQL(g, "localhost", replicationDatabase, "SELECT 1 AS UP FROM RDB$DATABASE;")).
			To(MatchRegexp(`UP\s+1`))
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

// replicaHasFile reports whether the n-th replica holds a file in its data
// directory.
func replicaHasFile(n int, name string) bool {
	cmd := exec.Command("kubectl", "exec", replicaPodName(n), "-n", namespace, "-c", firebirdContainer,
		"--", "test", "-f", replicationDataPath+name)
	_, err := utils.Run(cmd)
	return err == nil
}

// instanceReplicationSpecs exercises sync replication (spec.replicas) on a
// real Firebird 4.0+ server: the security database and the databases
// published, a replica seeded from the primary and streaming rows and DDL
// through "<name>-ro", writes refused there, a regular user logging in on
// it, a second replica seeded when scaled to 2, a database added later
// seeded to both and, once removed from spec.databases, dropped from both,
// a replica whose pod was deleted while the primary took writes marked
// Failed (the primary's commits carrying on) and seeded again with every
// row, both replicas serving reads during a major upgrade to 5.0.4 (from
// 4.x only) and seeded again on it, and everything removed again once scaled to 0 through the scale
// subresource.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceReplicationSpecs() {
	manifest := fmt.Sprintf(`
apiVersion: kubebird.github.io/v1
kind: Instance
metadata:
  name: %s
  namespace: %s
spec:
  image: firebirdsql/firebird
  version: %s
  databases:
    - name: "%s"
  storage:
    primary:
      size: 1Gi
  authentication:
    %s: {}
  backup: # a major upgrade needs it
    enabled: true
    backupOnDelete: false
    destinations:
      - local:
          storage:
            size: 1Gi
  replicas: 1
`, replicationInstanceName, namespace, replicationFirebirdVersion, replicationDatabase, replicationReader)
	major, _, _ := strings.Cut(replicationFirebirdVersion, ".")
	securityDatabase := "security" + major + ".fdb"

	Context("Instance replication", Ordered, func() {
		AfterAll(func() {
			By("deleting the e2e-replication Instance")
			cmd := exec.Command("kubectl", "delete", "instance", replicationInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", replicationPrimaryPVC, replicationBackupPVC, replicaPVC(0), replicaPVC(1),
				"-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", replicationSysdbaSecret, replicationReaderSecret,
				"-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
		})

		It("should publish the databases and seed the replica", func() {
			By("applying an Instance with one replica")
			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(manifest)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("recording both databases as published")
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.error}")).To(BeEmpty())
				g.Expect(strings.Fields(replicationJSONPath(g, "{.status.replication.publishedDatabases[*]}"))).
					To(ConsistOf(replicationDatabase, securityDatabase))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("seeding the replica, which then streams and is ready")
			Eventually(func(g Gomega) {
				expectReplicasStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			By("listing the replica in the primary's replication.conf for both databases")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "exec", replicationPodName, "-n", namespace, "-c", firebirdContainer,
					"--", "cat", "/opt/firebird/replication.conf")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("database = " + replicationDataPath + replicationDatabase))
				g.Expect(output).To(ContainSubstring("database = " + replicationDataPath + securityDatabase))
				g.Expect(strings.Count(output, "@"+replicaHost(0)+":")).To(Equal(2))
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("having published the database")
			Expect(replicationSQL(Default, "localhost", replicationDatabase,
				"SELECT RDB$ACTIVE_FLAG AS ACTIVE, RDB$AUTO_ENABLE AS AUTO FROM RDB$PUBLICATIONS;")).
				To(MatchRegexp(`ACTIVE\s+1\s+AUTO\s+1`))

			By("not setting FIREBIRD_ROOT_PASSWORD on the replica, and labelling it as one")
			cmd = exec.Command("kubectl", "get", "pod", replicaPodName(0), "-n", namespace,
				"-o", "jsonpath={.spec.containers[0].env[*].name} {.metadata.labels.app\\.kubernetes\\.io/component}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).NotTo(ContainSubstring("FIREBIRD_ROOT_PASSWORD"))
			Expect(output).To(HaveSuffix("firebird-replica"))

			By("letting the primary reach the replica's security database remotely")
			cmd = exec.Command("kubectl", "exec", replicaPodName(0), "-n", namespace, "-c", firebirdContainer,
				"--", "cat", "/opt/firebird/databases.conf")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("RemoteAccess = true"))

			By("giving it its own data PVC, and the headless and read-only Services, the latter routing to it")
			cmd = exec.Command("kubectl", "get", "pvc", replicaPVC(0), "-n", namespace, "-o", "jsonpath={.status.phase}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("Bound"))
			cmd = exec.Command("kubectl", "get", "service", replicationReplicaSTS, "-n", namespace, "-o", "jsonpath={.spec.clusterIP}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("None"))
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "endpointslices", "-n", namespace,
					"-l", "kubernetes.io/service-name="+replicationROService,
					"-o", "jsonpath={.items[*].endpoints[*].conditions.ready}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("true"))
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should replicate rows and DDL to the replica, refusing writes there", func() {
			By("creating a table and a row on the primary")
			waitForPrimaryServing()
			replicationSQL(Default, "localhost", replicationDatabase,
				"CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (1);\nCOMMIT;")

			By("reading them through the read-only Service")
			Eventually(func(g Gomega) {
				g.Expect(replicationSQL(g, replicationROHost, replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
					To(MatchRegexp(`N\s+1`))
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("refusing a write on the replica")
			output, err := replicationRunSQL(Default, "SYSDBA", replicationSysdbaSecret,
				replicationROHost+":"+replicationDataPath+replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			Expect(err).To(HaveOccurred())
			Expect(output).To(ContainSubstring("read-only"))
		})

		It("should let a regular user log in on the replica", func() {
			Eventually(func(g Gomega) {
				output, err := replicationRunSQL(g, replicationReader, replicationReaderSecret,
					replicationROHost+":"+replicationDataPath+replicationDatabase, "SELECT CURRENT_USER AS U FROM RDB$DATABASE;")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(MatchRegexp(`U\s+` + strings.ToUpper(replicationReader)))
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should seed a second replica when scaled to 2", func() {
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=2")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			By("reporting the Seeding phase while the primary is held")
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Seeding"))
			}, replicationSeedTimeout, 500*time.Millisecond).Should(Succeed())
			Eventually(func(g Gomega) {
				expectReplicasStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			By("reporting the replicas streaming only once the primary is ready")
			cmd = exec.Command("kubectl", "get", "pod", replicationPodName, "-n", namespace,
				"-o", `jsonpath={.status.conditions[?(@.type=="Ready")].status}`)
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("True"))
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, time.Minute, time.Second).Should(Succeed())

			By("holding the rows copied, and streaming new ones")
			waitForPrimaryServing()
			replicationSQL(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(replicationSQL(g, replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
						To(MatchRegexp(`N\s+2`), "replica %d", n)
				}
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should seed a database added later to every replica", func() {
			cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=json",
				"-p", fmt.Sprintf(`[{"op":"add","path":"/spec/databases/-","value":{"name":%q}}]`, replicationAddedDB))
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				expectReplicasStreaming(g, 2, securityDatabase, replicationDatabase, replicationAddedDB)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			waitForPrimaryServing()
			replicationSQL(Default, "localhost", replicationAddedDB,
				"CREATE TABLE ADDED (ID INTEGER);\nCOMMIT;\nINSERT INTO ADDED VALUES (1);\nCOMMIT;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(replicationSQL(g, replicaHost(n), replicationAddedDB, "SELECT COUNT(*) AS N FROM ADDED;")).
						To(MatchRegexp(`N\s+1`), "replica %d", n)
				}
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should drop a database removed from spec.databases from every replica", func() {
			cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=json",
				"-p", `[{"op":"remove","path":"/spec/databases/1"}]`)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				expectReplicasStreaming(g, 2, securityDatabase, replicationDatabase)
				for n := range 2 {
					g.Expect(replicaHasFile(n, replicationAddedDB)).To(BeFalse(), "replica %d", n)
					g.Expect(replicaHasFile(n, replicationDatabase)).To(BeTrue(), "replica %d", n)
				}
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
		})

		It("should reseed a replica that missed the primary's changes", func() {
			By("waiting for the primary to finish rolling out, since dropping a database changed its replication.conf")
			cmd := exec.Command("kubectl", "rollout", "status", "statefulset", replicationInstanceName,
				"-n", namespace, "--timeout=5m")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			waitForPrimaryServing()

			By("deleting a replica's pod while the primary takes writes, every commit succeeding until it's Failed")
			cmd = exec.Command("kubectl", "delete", "pod", replicaPodName(1), "-n", namespace, "--wait=false")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			statePath := "{.status.replication.replicas[1].state}"
			deadline := time.Now().Add(3 * time.Minute)
			rows := 2
			for {
				_, insertErr := replicationRunSQL(Default, "SYSDBA", replicationSysdbaSecret,
					"localhost:"+replicationDataPath+replicationDatabase,
					fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", 100+rows))
				// Failed, or already Seeding again: only a missed change
				// takes a Streaming replica out of Streaming here. The
				// primary may be restarting already, dropping the replica
				// from its replication.conf.
				if state := replicationJSONPath(Default, statePath); state != "Streaming" {
					if state == "Failed" {
						Expect(replicationJSONPath(Default, "{.status.replication.replicas[1].message}")).
							To(ContainSubstring("Missed the primary's changes to"))
					}
					break
				}
				Expect(insertErr).NotTo(HaveOccurred(), "a commit failed while a replica was unreachable")
				rows++
				Expect(time.Now()).To(BeTemporally("<", deadline), "replica 1 never failed")
				time.Sleep(500 * time.Millisecond)
			}
			Expect(replicationJSONPath(Default, "{.status.replication.replicas[0].state}")).To(Equal("Streaming"))

			By("having logged it in the replication.log kept on the primary's PVC")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "exec", replicationPodName, "-n", namespace, "-c", firebirdContainer,
					"--", "cat", replicationDataPath+".kubebird-replication.log")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring(replicaPodName(1) + "." + replicationReplicaSTS))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("seeding it again, holding every row")
			Eventually(func(g Gomega) {
				expectReplicasStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
			waitForPrimaryServing()
			count := replicationSQL(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(replicationSQL(g, replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
						To(Equal(count), "replica %d", n)
				}
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should reseed every replica on the new version after a major upgrade", func() {
			if major != "4" {
				Skip("needs a Firebird 4 Instance to upgrade to " + replicationUpgradeVersion)
			}
			count := replicationSQL(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
			cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=merge",
				"-p", fmt.Sprintf(`{"spec":{"version":%q}}`, replicationUpgradeVersion))
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("serving reads from the replicas while the primary is stopped for the upgrade")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", replicationPodName, "-n", namespace)
				_, err := utils.Run(cmd)
				g.Expect(err).To(HaveOccurred(), "the primary's pod should be stopped for the backup")
			}, 3*time.Minute, time.Second).Should(Succeed())
			password, err := getSecretField(replicationSysdbaSecret, "password")
			Expect(err).NotTo(HaveOccurred())
			cmd = exec.Command("kubectl", "exec", "-i", replicaPodName(0), "-n", namespace, "-c", firebirdContainer,
				"--", "isql", "-q", "-user", "SYSDBA", "-password", password, "localhost:"+replicationDataPath+replicationDatabase)
			cmd.Stdin = strings.NewReader("SET LIST ON;\nSELECT COUNT(*) AS N FROM MARKER;\nQUIT;\n")
			output, err := utils.Run(cmd)
			// Only until the upgrade restores onto the new version, which
			// restarts the replicas on it too.
			stage := replicationJSONPath(Default, "{.status.upgrade.stage}")
			_, _ = fmt.Fprintf(GinkgoWriter, "Upgrade stage while reading from a replica: %q\n", stage)
			if stage == "BackingUp" || stage == "Releasing" {
				Expect(err).NotTo(HaveOccurred())
				Expect(output).To(Equal(count))
			}

			By("seeding every replica again on the new version once the upgrade is done")
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.upgrade}")).To(BeEmpty())
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Ready"))
				expectReplicasStreaming(g, 2, "security5.fdb", replicationDatabase)
				for n := range 2 {
					cmd := exec.Command("kubectl", "get", "pod", replicaPodName(n), "-n", namespace,
						"-o", "jsonpath={.spec.containers[0].image}")
					image, err := utils.Run(cmd)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(image).To(HaveSuffix(":"+replicationUpgradeVersion), "replica %d", n)
				}
			}, replicationSeedTimeout+5*time.Minute, 2*time.Second).Should(Succeed())

			By("holding the restored rows, streaming new ones, and running the new version")
			waitForPrimaryServing()
			replicationSQL(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (1000);\nCOMMIT;")
			want := replicationSQL(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
			Expect(want).NotTo(Equal(count))
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(replicationSQL(g, replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
						To(Equal(want), "replica %d", n)
					g.Expect(replicationSQL(g, replicaHost(n), replicationDatabase,
						"SELECT RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION') AS V FROM RDB$DATABASE;")).
						To(MatchRegexp(`V\s+5\.0\.`), "replica %d", n)
				}
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should drop the replication setup once scaled to 0", func() {
			startTime := replicationPodField(Default, "{.status.startTime}")

			By("scaling the Instance to 0 replicas through the scale subresource")
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=0")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("deleting the replication Secret and status, and restarting the pod without replication.conf or replica-seed")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "secret", replicationSecret, "-n", namespace)
				_, err := utils.Run(cmd)
				g.Expect(err).To(HaveOccurred(), "the replication Secret should be gone")
				g.Expect(replicationJSONPath(g, "{.status.replication}")).To(BeEmpty())
				g.Expect(replicationPodField(g, "{.status.startTime}")).NotTo(Equal(startTime))
				g.Expect(replicationPodField(g, "{.spec.volumes[*].name}")).NotTo(ContainSubstring("replication"))
				g.Expect(replicationPodField(g, "{.spec.initContainers[*].name}")).NotTo(ContainSubstring("replica-seed"))
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(replicationJSONPath(g, "{.status.error}")).To(BeEmpty())
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("deleting the replicas' StatefulSet, Services, ConfigMap and PVCs")
			Eventually(func(g Gomega) {
				for _, object := range []string{
					"statefulset/" + replicationReplicaSTS, "service/" + replicationReplicaSTS,
					"service/" + replicationROService, "configmap/" + replicationReplicaSTS + "-aliases",
					"pvc/" + replicaPVC(0), "pvc/" + replicaPVC(1),
				} {
					cmd := exec.Command("kubectl", "get", object, "-n", namespace)
					_, err := utils.Run(cmd)
					g.Expect(err).To(HaveOccurred(), "%s should be gone", object)
				}
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}
