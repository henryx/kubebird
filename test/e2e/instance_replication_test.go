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
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

const (
	replicationInstanceName = "e2e-replication"
	replicationPrimaryPVC   = replicationInstanceName + "-0-data"
	replicationShadowPVC    = replicationInstanceName + "-0-shadow"
	replicationBackupPVC    = replicationInstanceName + "-backup"
	// replicationUpgradeVersion is the version a 4.x Instance is upgraded to.
	replicationUpgradeVersion = "5.0.4"
	replicationDatabase       = "repl.fdb"
	replicationAddedDB        = "added.fdb"
	replicationReader         = "reader"
	replicationReaderSecret   = replicationInstanceName + "-user-" + replicationReader
	replicationDataPath       = "/var/lib/firebird/data/"
	replicationSeedTimeout    = 8 * time.Minute
	// silentReplicaCommitLimit bounds a commit made while a replica doesn't
	// answer: the sidecar's proxy gives up after 3s connecting or 10s of
	// silence, Linux after over two minutes.
	silentReplicaCommitLimit = 30 * time.Second
)

// instanceReplicationSpecs exercises sync replication (spec.replicas) on a real Firebird 4.0+
// server: the security database and the databases published, a replica seeded from the primary and
// streaming rows and DDL through "<name>-ro", writes refused there, a regular user logging in on
// it, a scheduled backup taken from it (spec.backup.source), a second replica seeded when scaled to
// 2, a database added later seeded to both and, once removed from spec.databases, dropped from
// both, a replica whose pod was deleted while the primary took writes marked Failed (the primary's
// commits carrying on) and seeded again with every row, a replica that goes silent holding a commit
// for seconds only, whether the session was connected to it yet or not, a move to another release of
// the same major version and back with the primary held while the replicas restart (no seed, reads served through
// "<name>-ro" meanwhile), both replicas serving reads during a major upgrade to 5.0.4 (from 4.x
// only) and seeded again on it, and everything removed again once scaled to 0 through the scale
// subresource.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceReplicationSpecs() {
	repl := replicationInstance(replicationInstanceName)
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
      shadow: true # every member carries its own
  storage:
    primary:
      size: 1Gi
    shadow:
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

	Context("Instance replication", Ordered, Label(replicationLabel), func() {
		AfterAll(func() {
			By("deleting the e2e-replication Instance")
			cmd := exec.Command("kubectl", "delete", "instance", replicationInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", replicationPrimaryPVC, replicationShadowPVC, replicationBackupPVC,
				repl.replicaPVC(0), repl.replicaPVC(1), repl.replicaShadowPVC(0), repl.replicaShadowPVC(1),
				"-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", repl.sysdbaSecret(), replicationReaderSecret,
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
				g.Expect(repl.jsonPath(g, "{.status.error}")).To(BeEmpty())
				g.Expect(strings.Fields(repl.jsonPath(g, "{.status.replication.publishedDatabases[*]}"))).
					To(ConsistOf(replicationDatabase, securityDatabase))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("seeding the replica, which then streams and is ready")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			repl.expectReplicaShadow(0, replicationDatabase)

			By("listing the replica in the primary's replication.conf for both databases")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "cat", "/opt/firebird/replication.conf")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("database = " + replicationDataPath + replicationDatabase))
				g.Expect(output).To(ContainSubstring("database = " + replicationDataPath + securityDatabase))
				g.Expect(strings.Count(output, "@"+repl.proxyAddress(0)+"/")).To(Equal(2))
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("having published the database")
			Expect(repl.sql(Default, "localhost", replicationDatabase,
				"SELECT RDB$ACTIVE_FLAG AS ACTIVE, RDB$AUTO_ENABLE AS AUTO FROM RDB$PUBLICATIONS;")).
				To(MatchRegexp(`ACTIVE\s+1\s+AUTO\s+1`))

			By("not setting FIREBIRD_ROOT_PASSWORD on the replica, and labelling it as one")
			cmd = exec.Command("kubectl", "get", "pod", repl.replicaPodName(0), "-n", namespace,
				"-o", "jsonpath={.spec.containers[0].env[*].name} {.metadata.labels.app\\.kubernetes\\.io/component}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).NotTo(ContainSubstring("FIREBIRD_ROOT_PASSWORD"))
			Expect(output).To(HaveSuffix("firebird-replica"))

			By("letting the primary reach the replica's security database remotely")
			cmd = exec.Command("kubectl", "exec", repl.replicaPodName(0), "-n", namespace, "-c", firebirdContainer,
				"--", "cat", "/opt/firebird/databases.conf")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("RemoteAccess = true"))

			By("giving it its own data PVC, and the headless and read-only Services, the latter routing to it")
			cmd = exec.Command("kubectl", "get", "pvc", repl.replicaPVC(0), "-n", namespace, "-o", "jsonpath={.status.phase}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("Bound"))
			cmd = exec.Command("kubectl", "get", "service", repl.membersService(), "-n", namespace,
				"-o", "jsonpath={.spec.clusterIP}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("None"))
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "endpointslices", "-n", namespace,
					"-l", "kubernetes.io/service-name="+repl.roService(),
					"-o", "jsonpath={.items[*].endpoints[*].conditions.ready}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("true"))
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should replicate rows and DDL to the replica, refusing writes there", func() {
			By("creating a table and a row on the primary")
			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationDatabase,
				"CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (1);\nCOMMIT;")

			By("reading them through the read-only Service")
			Eventually(func(g Gomega) {
				g.Expect(repl.sql(g, repl.roHost(), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
					To(MatchRegexp(`N\s+1`))
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("refusing a write on the replica")
			output, err := repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(),
				repl.roHost()+":"+replicationDataPath+replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			Expect(err).To(HaveOccurred())
			Expect(output).To(ContainSubstring("read-only"))
		})

		It("should fence the primary while another member holds its Lease, and only then", func() {
			lease := string(repl) + "-primary"
			serverUp := func() bool {
				_, err := utils.Run(exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "pgrep", "-x", "firebird"))
				return err == nil
			}
			restarts := "{.status.containerStatuses[0].restartCount} {.status.initContainerStatuses[0].restartCount}"
			before := repl.podField(Default, restarts)
			scaleOperator := func(replicas int) {
				_, err := utils.Run(exec.Command("kubectl", "scale", "deployment/kubebird-controller-manager",
					"-n", namespace, fmt.Sprintf("--replicas=%d", replicas)))
				Expect(err).NotTo(HaveOccurred())
			}

			By("renewing the Lease as the primary member")
			Expect(serverUp()).To(BeTrue())
			output, err := utils.Run(exec.Command("kubectl", "get", "lease", lease, "-n", namespace,
				"-o", "jsonpath={.spec.holderIdentity} {.spec.renewTime}"))
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(HavePrefix(string(repl) + "-0 2"))
			// Each member's own Lease, renewed whatever its role.
			memberRenewed := func(member string) string {
				renewed, err := utils.Run(exec.Command("kubectl", "get", "lease", member, "-n", namespace,
					"-o", "jsonpath={.spec.renewTime}"))
				Expect(err).NotTo(HaveOccurred())
				return renewed
			}
			members := []string{string(repl) + "-0", repl.replicaMember(0)}
			for _, member := range members {
				Expect(memberRenewed(member)).NotTo(BeEmpty(), member)
			}

			By("stopping the operator, which would put the Lease back, and moving it to the replica")
			scaleOperator(0)
			DeferCleanup(scaleOperator, 1)
			Eventually(func(g Gomega) {
				pods, err := utils.Run(exec.Command("kubectl", "get", "pods", "-n", namespace,
					"-l", "control-plane=controller-manager", "-o", "name"))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(strings.TrimSpace(pods)).To(BeEmpty())
			}, time.Minute, time.Second).Should(Succeed())
			_, err = utils.Run(exec.Command("kubectl", "patch", "lease", lease, "-n", namespace, "--type=merge",
				"-p", fmt.Sprintf(`{"spec":{"holderIdentity":%q}}`, repl.replicaMember(0))))
			Expect(err).NotTo(HaveOccurred())

			By("stopping the server, and holding it past the liveness window")
			Eventually(serverUp, 30*time.Second, time.Second).Should(BeFalse())
			fenced := map[string]string{}
			for _, member := range members {
				fenced[member] = memberRenewed(member)
			}
			Consistently(serverUp, 100*time.Second, 5*time.Second).Should(BeFalse())
			Expect(repl.podField(Default, "{.status.containerStatuses[0].ready}")).To(Equal("false"))
			Expect(repl.podField(Default, restarts)).To(Equal(before))
			for _, member := range members {
				Expect(memberRenewed(member)).NotTo(Equal(fenced[member]), "%s stopped renewing its own Lease", member)
			}

			By("serving again once the operator puts the Lease back")
			scaleOperator(1)
			Eventually(func(g Gomega) {
				g.Expect(repl.podField(g, "{.status.containerStatuses[0].ready}")).To(Equal("true"))
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				repl.sql(g, "localhost", replicationDatabase, "SELECT COUNT(*) FROM RDB$DATABASE;")
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
			Expect(repl.podField(Default, restarts)).To(Equal(before))
		})

		It("should let a regular user log in on the replica", func() {
			Eventually(func(g Gomega) {
				output, err := repl.runSQL(g, replicationReader, replicationReaderSecret,
					repl.roHost()+":"+replicationDataPath+replicationDatabase, "SELECT CURRENT_USER AS U FROM RDB$DATABASE;")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(MatchRegexp(`U\s+` + strings.ToUpper(replicationReader)))
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should take scheduled backups from the replica when spec.backup.source is replica", func() {
			const cronJob = replicationInstanceName + "-backup-year"
			const job = replicationInstanceName + "-backup-from-replica"
			By("rendering the yearly CronJob against the read-only Service")
			cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=merge",
				"-p", `{"spec":{"backup":{"source":"replica","retention":{"year":"1y"}}}}`)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "cronjob", cronJob, "-n", namespace,
					"-o", "jsonpath={.spec.jobTemplate.spec.template.spec.containers[0].command[2]}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring(repl.roService() + "/3050:service_mgr"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("backing up from the replica in a Job created from it")
			createDetachedJob(job, cronJob)
			DeferCleanup(func() {
				cmd := exec.Command("kubectl", "delete", "job", job, "-n", namespace, "--ignore-not-found")
				_, _ = utils.Run(cmd)
			})
			cmd = exec.Command("kubectl", "wait", "--for=condition=complete", "job/"+job, "-n", namespace, "--timeout=3m")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			cmd = exec.Command("kubectl", "logs", "job/"+job, "-n", namespace)
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("Backing up from a replica"))

			// -kill: the database has a shadow, which a restore would
			// otherwise recreate at its path, the primary's own shadow file.
			By("restoring the backup as a read-only replica without -replica none, and writable with it")
			password, err := getSecretField(repl.sysdbaSecret(), "password")
			Expect(err).NotTo(HaveOccurred())
			cmd = exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer, "--", "sh", "-c",
				`set -e
F=$(ls /var/lib/firebird/backup/year/repl-*.fbk)
rm -f /tmp/as-replica.fdb /tmp/restored.fdb
gbak -create -kill "$F" /tmp/as-replica.fdb -user SYSDBA -password "$1"
gbak -create -kill -replica none "$F" /tmp/restored.fdb -user SYSDBA -password "$1"`, "sh", password)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func() {
				cmd := exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "rm", "-f", "/tmp/as-replica.fdb", "/tmp/restored.fdb")
				_, _ = utils.Run(cmd)
			})
			output, err = repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(), "/tmp/as-replica.fdb",
				"SELECT MON$REPLICA_MODE AS M FROM MON$DATABASE;")
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(MatchRegexp(`M\s+1`))
			output, err = repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(), "/tmp/restored.fdb",
				"SELECT MON$REPLICA_MODE AS M FROM MON$DATABASE;\nINSERT INTO MARKER VALUES (100);\nCOMMIT;\n"+
					"SELECT COUNT(*) AS N FROM MARKER WHERE ID IN (1, 100);")
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(MatchRegexp(`M\s+0`))
			Expect(output).To(MatchRegexp(`N\s+2`))

			By("removing the CronJob once retention is off again")
			cmd = exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=merge",
				"-p", `{"spec":{"backup":{"source":null,"retention":null}}}`)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "cronjob", cronJob, "-n", namespace, "--ignore-not-found", "-o", "name")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(BeEmpty())
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should seed a second replica when scaled to 2", func() {
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=2")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			By("reporting the Seeding phase while the primary is held")
			Eventually(func(g Gomega) {
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Seeding"))
			}, replicationSeedTimeout, 500*time.Millisecond).Should(Succeed())
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
			repl.expectReplicaShadow(1, replicationDatabase)

			By("reporting the replicas streaming only once the primary is ready")
			cmd = exec.Command("kubectl", "get", "pod", repl.podName(), "-n", namespace,
				"-o", `jsonpath={.status.conditions[?(@.type=="Ready")].status}`)
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("True"))
			Eventually(func(g Gomega) {
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, time.Minute, time.Second).Should(Succeed())

			By("holding the rows copied, and streaming new ones")
			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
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
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase, replicationAddedDB)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationAddedDB,
				"CREATE TABLE ADDED (ID INTEGER);\nCOMMIT;\nINSERT INTO ADDED VALUES (1);\nCOMMIT;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationAddedDB, "SELECT COUNT(*) AS N FROM ADDED;")).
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
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
				for n := range 2 {
					g.Expect(repl.replicaHasFile(n, replicationAddedDB)).To(BeFalse(), "replica %d", n)
					g.Expect(repl.replicaHasFile(n, replicationDatabase)).To(BeTrue(), "replica %d", n)
				}
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
		})

		It("should reseed a replica that missed the primary's changes", func() {
			By("waiting for the primary to finish rolling out, since dropping a database changed its replication.conf")
			cmd := exec.Command("kubectl", "rollout", "status", "statefulset", replicationInstanceName+"-0",
				"-n", namespace, "--timeout=5m")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			repl.waitForPrimaryServing()
			revision := repl.primaryRevision()
			logged := len(repl.replicationLog(Default))

			By("planting a database file the primary doesn't have on the replica, which its full reseed removes")
			cmd = exec.Command("kubectl", "exec", repl.replicaPodName(1), "-n", namespace, "-c", firebirdContainer,
				"--", "touch", replicationDataPath+"stale.fdb")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("deleting a replica's pod while the primary takes writes, every commit succeeding until it's Failed")
			cmd = exec.Command("kubectl", "delete", "pod", repl.replicaPodName(1), "-n", namespace, "--wait=false")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			// State and message in one read: read apart, a reseed can start
			// between them, a Failed state then paired with "Seeding from the
			// primary".
			statusPath := `{.status.replication.replicas[1].state}{"\n"}{.status.replication.replicas[0].state}{"\n"}` +
				`{.status.replication.replicas[1].message}`
			var other string
			deadline := time.Now().Add(3 * time.Minute)
			rows := 2
			for {
				start := time.Now()
				_, insertErr := repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(),
					"localhost:"+replicationDataPath+replicationDatabase,
					fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", 100+rows))
				took := time.Since(start)
				// Failed, or already Seeding again: only a missed change
				// takes a Streaming replica out of Streaming here. The
				// primary may be restarting already, dropping the replica
				// from its replication.conf.
				fields := strings.SplitN(repl.jsonPath(Default, statusPath), "\n", 3)
				Expect(fields).To(HaveLen(3))
				state, message := fields[0], fields[2]
				other = fields[1]
				if state != "Streaming" {
					if state == "Failed" {
						Expect(message).To(ContainSubstring("Missed the primary's changes to"))
					}
					break
				}
				Expect(insertErr).NotTo(HaveOccurred(), "a commit failed while a replica was unreachable")
				Expect(took).To(BeNumerically("<", silentReplicaCommitLimit), "a commit waited for the unreachable replica")
				rows++
				Expect(time.Now()).To(BeTemporally("<", deadline), "replica 1 never failed")
				time.Sleep(500 * time.Millisecond)
			}

			By("seeding it again, holding every row")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			By("having logged it in the replication.log kept on the primary's PVC")
			repl.waitForPrimaryServing()
			named, unnamed := replicationLogErrors(repl.replicationLog(Default)[logged:], repl.proxyAddress(1))
			Expect(named+unnamed).To(BeNumerically(">", 0), "the primary logged no error")
			if unnamed == 0 {
				Expect(other).To(Equal("Streaming"), "a replica that missed nothing was failed")
				// The seed's hold only: the Failed replica stayed in the
				// primary's replication.conf until its seed.
				Expect(repl.primaryRevision()).To(Equal(revision+1), "the primary restarted more than once")
			} else {
				// A session was connected to the replica as its pod went:
				// the error names none, so both are seeded, apart when the
				// deleted pod isn't back as the other's seed starts.
				By("having lost an open connection, so every replica was seeded again")
				Expect(repl.primaryRevision()).To(SatisfyAny(Equal(revision+1), Equal(revision+2)),
					"the primary restarted more than twice")
			}
			Expect(repl.replicaHasFile(1, "stale.fdb")).To(BeFalse(), "the full reseed left a stale database file")
			Expect(repl.replicaHasFile(1, replicationDatabase)).To(BeTrue())
			repl.expectSameMarkers(2)
		})

		It("should hold a commit for seconds only when a replica goes silent before the session connects", func() {
			repl.waitForPrimaryServing()
			revision := repl.primaryRevision()
			logged := len(repl.replicationLog(Default))
			reconnect := silencePod(repl.replicaPodName(1))
			defer reconnect()

			start := time.Now()
			output, err := repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(),
				"localhost:"+replicationDataPath+replicationDatabase, "INSERT INTO MARKER VALUES (500);\nCOMMIT;")
			took := time.Since(start)
			Expect(err).NotTo(HaveOccurred(), "the commit failed:\n%s", output)
			_, _ = fmt.Fprintf(GinkgoWriter, "the commit took %s\n", took)
			// So that the rule did silence it.
			Expect(took).To(BeNumerically(">", 2*time.Second), "the replica answered")
			Expect(took).To(BeNumerically("<", silentReplicaCommitLimit))

			By("failing that replica only")
			Eventually(func(g Gomega) {
				states := strings.Fields(repl.jsonPath(g, "{.status.replication.replicas[*].state}"))
				g.Expect(states).To(HaveLen(2))
				g.Expect(states[1]).NotTo(Equal("Streaming"))
				g.Expect(states[0]).To(Equal("Streaming"))
			}, 2*time.Minute, 500*time.Millisecond).Should(Succeed())
			reconnect()

			By("seeding it again, every member holding the same rows")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
			Expect(repl.primaryRevision()).To(Equal(revision+1), "the primary restarted more than once")
			repl.waitForPrimaryServing()
			named, unnamed := replicationLogErrors(repl.replicationLog(Default)[logged:], repl.proxyAddress(1))
			Expect(named).To(BeNumerically(">", 0), "the primary's log doesn't name the replica")
			Expect(unnamed).To(BeZero(), "the primary's log has an error naming no replica")
			repl.expectSameMarkers(2, 500)
		})

		It("should hold a commit for seconds only when a replica goes silent under a connected session", func() {
			repl.waitForPrimaryServing()
			seedID := repl.jsonPath(Default, "{.status.replication.seedID}")
			password, err := getSecretField(repl.sysdbaSecret(), "password")
			Expect(err).NotTo(HaveOccurred())

			By("connecting a session to both replicas with a first commit")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, "kubectl", "exec", "-i", repl.podName(), "-n", namespace, "-c", firebirdContainer,
				"--", "isql", "-q", "-user", "SYSDBA", "-password", password,
				"localhost:"+replicationDataPath+replicationDatabase)
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			cmd.WaitDelay = 5 * time.Second
			session, err := cmd.StdinPipe()
			Expect(err).NotTo(HaveOccurred())
			Expect(cmd.Start()).To(Succeed())
			_, err = io.WriteString(session, "SET BAIL ON;\nINSERT INTO MARKER VALUES (501);\nCOMMIT;\n")
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase,
						"SELECT COUNT(*) AS N FROM MARKER WHERE ID = 501;")).To(MatchRegexp(`N\s+1`), "replica %d", n)
				}
			}, time.Minute, time.Second).Should(Succeed())

			reconnect := silencePod(repl.replicaPodName(1))
			defer reconnect()
			start := time.Now()
			_, err = io.WriteString(session, "INSERT INTO MARKER VALUES (502);\nCOMMIT;\nQUIT;\n")
			Expect(err).NotTo(HaveOccurred())
			Expect(session.Close()).To(Succeed())
			err = cmd.Wait()
			took := time.Since(start)
			Expect(err).NotTo(HaveOccurred(), "the commit failed:\n%s", output.String())
			_, _ = fmt.Fprintf(GinkgoWriter, "the commit took %s\n", took)
			Expect(took).To(BeNumerically(">", 5*time.Second), "the replica answered")
			Expect(took).To(BeNumerically("<", silentReplicaCommitLimit))

			// Firebird stops sending the session's changes to all of them.
			By("failing every replica")
			Eventually(func(g Gomega) {
				states := strings.Fields(repl.jsonPath(g, "{.status.replication.replicas[*].state}"))
				g.Expect(states).To(HaveLen(2))
				g.Expect(states).NotTo(ContainElement("Streaming"))
			}, 2*time.Minute, 500*time.Millisecond).Should(Succeed())
			reconnect()

			By("seeding them again, every member holding the same rows")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
			Expect(repl.jsonPath(Default, "{.status.replication.seedID}")).NotTo(Equal(seedID))
			repl.waitForPrimaryServing()
			repl.expectSameMarkers(2, 501, 502)
		})

		It("should roll a version change within the major version with the primary held, and back", func() {
			other := otherPatchRelease(replicationFirebirdVersion)
			if other == "" {
				Skip("no other release of Firebird " + replicationFirebirdVersion + " to move to")
			}
			repl.waitForPrimaryServing()
			repl.startReaderPod()
			rows := 1000
			for _, version := range []string{other, replicationFirebirdVersion} {
				By("moving to " + version)
				seedID := repl.jsonPath(Default, "{.status.replication.seedID}")
				password, err := getSecretField(repl.sysdbaSecret(), "password")
				Expect(err).NotTo(HaveOccurred())
				cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace,
					"--type=merge", "-p", fmt.Sprintf(`{"spec":{"version":%q}}`, version))
				_, err = utils.Run(cmd)
				Expect(err).NotTo(HaveOccurred())

				By("reporting Upgrading, with reads served through " + repl.roService() + " while the replicas restart")
				reader := repl.startRestartReader(password)
				DeferCleanup(func() { reader.stop() }) // when the rollout fails before stop below
				sawUpgrading := false
				Eventually(func(g Gomega) {
					if repl.jsonPath(g, "{.status.phase}") == "Upgrading" {
						sawUpgrading = true
					}
					for n := range 2 {
						// Checked on every poll, so StopTrying fails at once.
						if state := repl.jsonPath(g, fmt.Sprintf("{.status.replication.replicas[%d].state}", n)); state != "Streaming" {
							StopTrying(fmt.Sprintf("replica %d is %s during the rollout", n, state)).Now()
						}
						g.Expect(podVersion(g, repl.replicaPodName(n))).To(Equal(version), "replica %d", n)
						g.Expect(podVersionLabel(g, repl.replicaPodName(n))).To(Equal(version), "replica %d's label", n)
					}
					g.Expect(podVersion(g, repl.podName())).To(Equal(version))
					g.Expect(repl.jsonPath(g, "{.status.replication.rollout}")).To(BeEmpty())
					g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
					g.Expect(repl.jsonPath(g, "{.status.firebirdVersion}")).To(Equal(version))
				}, 10*time.Minute, time.Second).Should(Succeed())
				Expect(sawUpgrading).To(BeTrue(), "the Upgrading phase was never reported")
				served, attempts, failures := reader.stop()
				Expect(served).To(BeTrue(), "no read served through %s while the replicas restarted (%d attempted): %v",
					repl.roService(), attempts, failures)
				Expect(repl.jsonPath(Default, "{.status.replication.seedID}")).NotTo(Equal(seedID), "the primary was never held")

				By("having started the primary's server only once both replicas were recreated")
				started := repl.podField(Default,
					fmt.Sprintf(`{.status.containerStatuses[?(@.name=="%s")].state.running.startedAt}`, firebirdContainer))
				primaryStart, err := time.Parse(time.RFC3339, started)
				Expect(err).NotTo(HaveOccurred())
				for n := range 2 {
					cmd := exec.Command("kubectl", "get", "pod", repl.replicaPodName(n), "-n", namespace,
						"-o", "jsonpath={.metadata.creationTimestamp}")
					output, err := utils.Run(cmd)
					Expect(err).NotTo(HaveOccurred())
					created, err := time.Parse(time.RFC3339, output)
					Expect(err).NotTo(HaveOccurred())
					Expect(created).To(BeTemporally("<=", primaryStart), "replica %d recreated after the primary's server started", n)
				}

				By("streaming new rows to both replicas, with no seed")
				repl.waitForPrimaryServing()
				rows++
				repl.sql(Default, "localhost", replicationDatabase, fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", rows))
				count := repl.sql(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
				Eventually(func(g Gomega) {
					for n := range 2 {
						g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
							To(Equal(count), "replica %d", n)
					}
				}, time.Minute, 2*time.Second).Should(Succeed())
				repl.expectStreaming(Default, 2, securityDatabase, replicationDatabase)
				expectNoReconcileError(replicationInstanceName)
			}
		})

		It("should reseed every replica on the new version after a major upgrade", func() {
			if major != "4" {
				Skip("needs a Firebird 4 Instance to upgrade to " + replicationUpgradeVersion)
			}
			count := repl.sql(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
			cmd := exec.Command("kubectl", "patch", "instance", replicationInstanceName, "-n", namespace, "--type=merge",
				"-p", fmt.Sprintf(`{"spec":{"version":%q}}`, replicationUpgradeVersion))
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("serving reads from the replicas while the primary is stopped for the upgrade")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", repl.podName(), "-n", namespace)
				_, err := utils.Run(cmd)
				g.Expect(err).To(HaveOccurred(), "the primary's pod should be stopped for the backup")
			}, 3*time.Minute, time.Second).Should(Succeed())
			password, err := getSecretField(repl.sysdbaSecret(), "password")
			Expect(err).NotTo(HaveOccurred())
			cmd = exec.Command("kubectl", "exec", "-i", repl.replicaPodName(0), "-n", namespace, "-c", firebirdContainer,
				"--", "isql", "-q", "-user", "SYSDBA", "-password", password, "localhost:"+replicationDataPath+replicationDatabase)
			cmd.Stdin = strings.NewReader("SET LIST ON;\nSELECT COUNT(*) AS N FROM MARKER;\nQUIT;\n")
			output, err := utils.Run(cmd)
			// Only until the upgrade restores onto the new version, which
			// restarts the replicas on it too.
			stage := repl.jsonPath(Default, "{.status.upgrade.stage}")
			_, _ = fmt.Fprintf(GinkgoWriter, "Upgrade stage while reading from a replica: %q\n", stage)
			if stage == "BackingUp" || stage == "Releasing" {
				Expect(err).NotTo(HaveOccurred())
				Expect(output).To(Equal(count))
			}

			By("seeding every replica again on the new version once the upgrade is done")
			Eventually(func(g Gomega) {
				g.Expect(repl.jsonPath(g, "{.status.upgrade}")).To(BeEmpty())
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
				repl.expectStreaming(g, 2, "security5.fdb", replicationDatabase)
				for n := range 2 {
					cmd := exec.Command("kubectl", "get", "pod", repl.replicaPodName(n), "-n", namespace,
						"-o", "jsonpath={.spec.containers[0].image}")
					image, err := utils.Run(cmd)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(image).To(HaveSuffix(":"+replicationUpgradeVersion), "replica %d", n)
				}
			}, replicationSeedTimeout+5*time.Minute, 2*time.Second).Should(Succeed())

			By("holding the restored rows, streaming new ones, and running the new version")
			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (1000);\nCOMMIT;")
			want := repl.sql(Default, "localhost", replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
			Expect(want).NotTo(Equal(count))
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")).
						To(Equal(want), "replica %d", n)
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase,
						"SELECT RDB$GET_CONTEXT('SYSTEM', 'ENGINE_VERSION') AS V FROM RDB$DATABASE;")).
						To(MatchRegexp(`V\s+5\.0\.`), "replica %d", n)
				}
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should drop the replication setup once scaled to 0", func() {
			startTime := repl.podField(Default, "{.status.startTime}")

			By("scaling the Instance to 0 replicas through the scale subresource")
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=0")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("deleting the replication Secret and status, and restarting the pod without replication.conf or replica-seed")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "secret", repl.replicationSecret(), "-n", namespace)
				_, err := utils.Run(cmd)
				g.Expect(err).To(HaveOccurred(), "the replication Secret should be gone")
				g.Expect(repl.jsonPath(g, "{.status.replication}")).To(BeEmpty())
				g.Expect(repl.podField(g, "{.status.startTime}")).NotTo(Equal(startTime))
				g.Expect(repl.podField(g, "{.spec.volumes[*].name}")).NotTo(ContainSubstring("replication"))
				g.Expect(repl.podField(g, "{.spec.initContainers[*].name}")).NotTo(ContainSubstring("replica-seed"))
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(repl.jsonPath(g, "{.status.error}")).To(BeEmpty())
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("deleting the replica members' StatefulSets and PVCs, the Services and the ConfigMap")
			Eventually(func(g Gomega) {
				for _, object := range []string{
					"statefulset/" + repl.replicaMember(0), "statefulset/" + repl.replicaMember(1),
					"service/" + repl.membersService(), "service/" + repl.roService(),
					"configmap/" + repl.replicaAliases(), "pvc/" + repl.replicaPVC(0), "pvc/" + repl.replicaPVC(1),
					"pvc/" + repl.replicaShadowPVC(0), "pvc/" + repl.replicaShadowPVC(1),
				} {
					cmd := exec.Command("kubectl", "get", object, "-n", namespace)
					_, err := utils.Run(cmd)
					g.Expect(err).To(HaveOccurred(), "%s should be gone", object)
				}
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}
