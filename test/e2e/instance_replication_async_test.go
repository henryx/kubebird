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
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

const (
	asyncReplicationInstanceName = "e2e-async-replication"
	// asyncReplicationArchive is the replication volume's archive root,
	// as mounted in the primary's firebird container.
	asyncReplicationArchive = "/var/lib/firebird/replication/archive/"
	// asyncShipTimeout bounds how long a committed change takes to reach a
	// replica: the 5s archive timeout, the copy, and the replica's own
	// polling of its source directory.
	asyncShipTimeout = 2 * time.Minute
)

// instanceAsyncReplicationSpecs exercises async replication (spec.replicas
// with replication.mode async) on a real Firebird 4.0+ server, its
// journal segments shipped through a ReadWriteMany volume from the NFS
// server the suite deploys (see setupNFS): a replica seeded and marked to
// receive both databases' segments, rows and DDL reaching it through
// "<name>-ro" while it refuses writes, a replica whose pod was deleted
// while the primary took writes staying Streaming and catching up on
// every row without a reseed or a primary restart (unlike sync), a second
// replica seeded when scaled to 2, a database added later seeded to both
// and, once removed, dropped from both with its segments no longer
// delivered, the archive directory of a replica scaled away deleted, and
// the replication volume deleted once scaled to 0.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceAsyncReplicationSpecs() {
	repl := replicationInstance(asyncReplicationInstanceName)
	replicationPVC := asyncReplicationInstanceName + "-replication"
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
  replicas: 1
  replication:
    mode: async
    async:
      archiveTimeoutSeconds: 5
      storage:
        class: %s
        size: 256Mi
`, asyncReplicationInstanceName, namespace, replicationFirebirdVersion, replicationDatabase, nfsStorageClass)
	major, _, _ := strings.Cut(replicationFirebirdVersion, ".")
	securityDatabase := "security" + major + ".fdb"

	// primaryLs lists path in the primary's firebird container.
	primaryLs := func(path string) (string, error) {
		cmd := exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
			"--", "ls", "-A", path)
		return utils.Run(cmd)
	}
	// count returns MARKER's row count on host, as isql prints it.
	count := func(g Gomega, host string) string {
		return repl.sql(g, host, replicationDatabase, "SELECT COUNT(*) AS N FROM MARKER;")
	}

	Context("Instance async replication", Ordered, Label(replicationLabel), func() {
		AfterEach(func() {
			if CurrentSpecReport().Failed() {
				dumpAsyncReplicationState(repl)
			}
		})

		AfterAll(func() {
			By("deleting the e2e-async-replication Instance")
			cmd := exec.Command("kubectl", "delete", "instance", asyncReplicationInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", asyncReplicationInstanceName+"-0-data", replicationPVC,
				repl.replicaPVC(0), repl.replicaPVC(1), "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", repl.sysdbaSecret(), "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
		})

		It("should seed the replica and mark it to receive the journal segments", func() {
			By("applying an Instance with one async replica")
			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(manifest)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("seeding the replica, which then streams and is ready")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			By("binding the replication PVC as ReadWriteMany on the NFS storage class")
			cmd = exec.Command("kubectl", "get", "pvc", replicationPVC, "-n", namespace,
				"-o", "jsonpath={.status.phase} {.spec.accessModes[*]} {.spec.storageClassName}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("Bound ReadWriteMany " + nfsStorageClass))

			By("journaling both databases in the primary's replication.conf, with no sync replica")
			cmd = exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
				"--", "cat", "/opt/firebird/replication.conf")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			for _, db := range []string{securityDatabase, replicationDatabase} {
				Expect(output).To(ContainSubstring("journal_directory = " + replicationDataPath + ".kubebird-journal/" + db))
			}
			Expect(output).To(ContainSubstring("journal_archive_timeout = 5"))
			Expect(output).NotTo(ContainSubstring("sync_replica"))

			By("listing both databases in the replica's own replication.conf")
			// Created with the Instance, before the database existed: CI
			// once found it started without repl.fdb, never applying its
			// segments, when the file came from a ConfigMap.
			cmd = exec.Command("kubectl", "exec", repl.replicaPodName(0), "-n", namespace, "-c", firebirdContainer,
				"--", "cat", "/opt/firebird/replication.conf")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			for _, db := range []string{securityDatabase, replicationDatabase} {
				Expect(output).To(ContainSubstring("database = " + replicationDataPath + db + "\n"))
				Expect(output).To(ContainSubstring("journal_source_directory = /var/lib/firebird/replication/" + db + "\n"))
			}

			By("marking the replica's archive directories to receive both databases' segments")
			for _, db := range []string{securityDatabase, replicationDatabase} {
				output, err := primaryLs(asyncReplicationArchive + repl.replicaPodName(0) + "/" + db)
				Expect(err).NotTo(HaveOccurred())
				Expect(output).To(ContainSubstring(".kubebird-receive"), db)
			}
		})

		It("should ship rows and DDL to the replica, refusing writes there", func() {
			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationDatabase,
				"CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (1);\nCOMMIT;")

			By("reading them through the read-only Service")
			Eventually(func(g Gomega) {
				g.Expect(count(g, repl.roHost())).To(MatchRegexp(`N\s+1`))
			}, asyncShipTimeout, 2*time.Second).Should(Succeed())

			By("refusing a write on the replica")
			output, err := repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(),
				repl.roHost()+":"+replicationDataPath+replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			Expect(err).To(HaveOccurred())
			Expect(output).To(ContainSubstring("read-only"))
		})

		It("should keep a restarted replica streaming, catching up on what it missed", func() {
			primaryStart := repl.podField(Default, "{.status.startTime}")
			seedID := repl.jsonPath(Default, "{.status.replication.seedID}")

			By("deleting the replica's pod while the primary commits a row every half second")
			cmd := exec.Command("kubectl", "delete", "pod", repl.replicaPodName(0), "-n", namespace, "--wait=false")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			for id := 100; id < 130; id++ {
				_, err := repl.runSQL(Default, "SYSDBA", repl.sysdbaSecret(),
					"localhost:"+replicationDataPath+replicationDatabase, fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", id))
				Expect(err).NotTo(HaveOccurred(), "a commit failed while the replica was down")
				Expect(repl.jsonPath(Default, "{.status.replication.replicas[0].state}")).To(Equal("Streaming"),
					"a restarted async replica misses nothing, so it's never Failed")
				time.Sleep(500 * time.Millisecond)
			}

			By("catching up on every row once back, with no seed and no primary restart")
			want := count(Default, "localhost")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(count(g, repl.replicaHost(0))).To(Equal(want))
			}, asyncShipTimeout+2*time.Minute, 2*time.Second).Should(Succeed())
			Expect(repl.jsonPath(Default, "{.status.replication.seedID}")).To(Equal(seedID))
			Expect(repl.podField(Default, "{.status.startTime}")).To(Equal(primaryStart))
		})

		It("should keep the primary serving while the replication volume hangs", func() {
			primaryStart := repl.podField(Default, "{.status.startTime}")
			seedID := repl.jsonPath(Default, "{.status.replication.seedID}")
			password, err := getSecretField(repl.sysdbaSecret(), "password")
			Expect(err).NotTo(HaveOccurred())
			// commit inserts a row in a session of its own, so its detach
			// archives a segment (the last detach always does), bounded:
			// with a hung archive command the detach never returned, and
			// new logins failed (4.0.3) or hung (5.0.4).
			commit := func(id int) (string, error) {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				cmd := exec.CommandContext(ctx, "kubectl", "exec", "-i", repl.podName(), "-n", namespace,
					"-c", firebirdContainer, "--", "isql", "-q", "-user", "SYSDBA", "-password", password,
					"localhost:"+replicationDataPath+replicationDatabase)
				cmd.Stdin = strings.NewReader(fmt.Sprintf("SET BAIL ON;\nINSERT INTO MARKER VALUES (%d);\nCOMMIT;\nQUIT;\n", id))
				cmd.WaitDelay = 5 * time.Second
				return utils.Run(cmd)
			}

			reconnect := cutNodeFromNFS()
			defer reconnect()
			By("seeing the replication volume hang in the primary's pod")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "sh", "-c", "timeout 5 stat -f "+asyncReplicationArchive+"; echo status=$?")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("status=124"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("committing rows in new sessions while it hangs")
			const spill = "ls /var/lib/firebird/data/.kubebird-spill/" + replicationDatabase
			spilled := func(g Gomega) []string {
				output, err := utils.Run(exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "sh", "-c", spill))
				g.Expect(err).NotTo(HaveOccurred())
				return strings.Fields(output)
			}
			for id := 200; id < 205; id++ {
				start := time.Now()
				output, err := commit(id)
				took := time.Since(start)
				Expect(err).NotTo(HaveOccurred(), "commit %d with the replication volume hung:\n%s", id, output)
				_, _ = fmt.Fprintf(GinkgoWriter, "commit %d took %s\n", id, took)
				if id > 200 {
					// 2 more seconds each while Firebird kept the segments.
					Expect(took).To(BeNumerically("<", 6*time.Second), "commit %d waited for the volume", id)
				}
			}
			Expect(repl.podField(Default, "{.status.startTime}")).To(Equal(primaryStart))
			Expect(spilled(Default)).To(HaveLen(5))
			want := count(Default, "localhost")

			reconnect()
			By("shipping every row once the volume is back, the database idle, with no seed and no primary restart")
			// Nothing attaches to the primary's database here: Firebird
			// itself only retries a segment while something does.
			Eventually(func(g Gomega) {
				g.Expect(spilled(g)).To(BeEmpty())
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(count(g, repl.replicaHost(0))).To(Equal(want))
			}, 8*time.Minute, 10*time.Second).Should(Succeed())
			Expect(repl.jsonPath(Default, "{.status.replication.seedID}")).To(Equal(seedID))
			Expect(repl.podField(Default, "{.status.startTime}")).To(Equal(primaryStart))
			expectNoReconcileError(asyncReplicationInstanceName)
		})

		It("should ship nothing while the volume belongs to another primary", func() {
			// As a promotion leaves it to an old primary still running.
			inPrimary := func(script string) string {
				output, err := utils.Run(exec.Command("kubectl", "exec", repl.podName(), "-n", namespace, "-c", firebirdContainer,
					"--", "sh", "-c", script))
				Expect(err).NotTo(HaveOccurred())
				return strings.TrimSpace(output)
			}
			const epochFile = "/var/lib/firebird/replication/.kubebird-epoch"
			own := inPrimary("printenv KUBEBIRD_EPOCH")
			Expect(own).To(HaveSuffix(" 0"))
			Expect(inPrimary("cat " + epochFile)).To(Equal(own))
			before := count(Default, repl.replicaHost(0))
			Expect(before).To(Equal(count(Default, "localhost")))

			inPrimary("echo 'another-uid 1' > " + epochFile)
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (900);\nCOMMIT;")
			Consistently(func(g Gomega) {
				g.Expect(count(g, repl.replicaHost(0))).To(Equal(before))
			}, 30*time.Second, 5*time.Second).Should(Succeed())

			By("shipping it, with no gap, once the volume is this primary's again")
			inPrimary("printenv KUBEBIRD_EPOCH > " + epochFile)
			// Not a row on every poll: the replica, a few seconds behind,
			// would never hold them all. Counting on the primary attaches
			// to it, which is enough for Firebird to retry.
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (901);\nCOMMIT;")
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
				g.Expect(count(g, repl.replicaHost(0))).To(Equal(count(g, "localhost")))
			}, asyncShipTimeout, 5*time.Second).Should(Succeed())
			expectNoReconcileError(asyncReplicationInstanceName)
		})

		It("should seed a second replica when scaled to 2", func() {
			cmd := exec.Command("kubectl", "scale", "instance", asyncReplicationInstanceName, "-n", namespace, "--replicas=2")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			By("holding the rows copied, and receiving new ones")
			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")
			want := count(Default, "localhost")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(count(g, repl.replicaHost(n))).To(Equal(want), "replica %d", n)
				}
			}, asyncShipTimeout, 2*time.Second).Should(Succeed())
		})

		It("should seed a database added later, and drop it once removed", func() {
			cmd := exec.Command("kubectl", "patch", "instance", asyncReplicationInstanceName, "-n", namespace, "--type=json",
				"-p", fmt.Sprintf(`[{"op":"add","path":"/spec/databases/-","value":{"name":%q}}]`, replicationAddedDB))
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase, replicationAddedDB)
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())

			repl.waitForPrimaryServing()
			repl.sql(Default, "localhost", replicationAddedDB,
				"CREATE TABLE ADDED (ID INTEGER);\nCOMMIT;\nINSERT INTO ADDED VALUES (1);\nCOMMIT;")
			Eventually(func(g Gomega) {
				for n := range 2 {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationAddedDB, "SELECT COUNT(*) AS N FROM ADDED;")).
						To(MatchRegexp(`N\s+1`), "replica %d", n)
				}
			}, asyncShipTimeout, 2*time.Second).Should(Succeed())

			By("dropping it from both replicas once removed, no longer delivering its segments")
			cmd = exec.Command("kubectl", "patch", "instance", asyncReplicationInstanceName, "-n", namespace, "--type=json",
				"-p", `[{"op":"remove","path":"/spec/databases/1"}]`)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
				for n := range 2 {
					g.Expect(repl.replicaHasFile(n, replicationAddedDB)).To(BeFalse(), "replica %d", n)
					g.Expect(repl.replicaHasFile(n, replicationDatabase)).To(BeTrue(), "replica %d", n)
					output, err := primaryLs(asyncReplicationArchive + repl.replicaPodName(n) + "/" + replicationAddedDB)
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(output).NotTo(ContainSubstring(".kubebird-receive"), "replica %d", n)
				}
			}, replicationSeedTimeout, 2*time.Second).Should(Succeed())
		})

		It("should roll a version change within the major version onto the replicas first, and back", func() {
			other := otherPatchRelease(replicationFirebirdVersion)
			if other == "" {
				Skip("no other release of Firebird " + replicationFirebirdVersion + " to move to")
			}
			seedID := repl.jsonPath(Default, "{.status.replication.seedID}")
			previous := replicationFirebirdVersion
			id := 3000
			for _, version := range []string{other, replicationFirebirdVersion} {
				By("moving to " + version + " while the primary commits a row on every poll")
				cmd := exec.Command("kubectl", "patch", "instance", asyncReplicationInstanceName, "-n", namespace,
					"--type=merge", "-p", fmt.Sprintf(`{"spec":{"version":%q}}`, version))
				_, err := utils.Run(cmd)
				Expect(err).NotTo(HaveOccurred())
				Eventually(func(g Gomega) {
					// Fails while the primary restarts, once.
					id++
					_, _ = repl.runSQL(g, "SYSDBA", repl.sysdbaSecret(), "localhost:"+replicationDataPath+replicationDatabase,
						fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", id))

					primary := podVersion(g, repl.podName())
					for n := range 2 {
						replica := podVersion(g, repl.replicaPodName(n))
						if primary != "" && replica != "" {
							// Checked on every poll, so StopTrying fails at once.
							if compareVersions(replica, primary) < 0 {
								StopTrying(fmt.Sprintf("replica %d runs %s, older than the primary's %s", n, replica, primary)).Now()
							}
						}
						g.Expect(replica).To(Equal(version), "replica %d", n)
						g.Expect(podVersionLabel(g, repl.replicaPodName(n))).To(Equal(version), "replica %d's label", n)
					}
					g.Expect(primary).To(Equal(version))
					g.Expect(repl.jsonPath(g, "{.status.firebirdVersion}")).To(Equal(version))
					repl.expectStreaming(g, 2, securityDatabase, replicationDatabase)
				}, 8*time.Minute, 3*time.Second).Should(Succeed())

				By("having recreated the side moving to the newer release first")
				// Polling may miss a short window: the pods' creation
				// times can't.
				created := func(pod string) time.Time {
					cmd := exec.Command("kubectl", "get", "pod", pod, "-n", namespace,
						"-o", "jsonpath={.metadata.creationTimestamp}")
					output, err := utils.Run(cmd)
					Expect(err).NotTo(HaveOccurred())
					at, err := time.Parse(time.RFC3339, output)
					Expect(err).NotTo(HaveOccurred())
					return at
				}
				primary := created(repl.podName())
				for n := range 2 {
					replica := created(repl.replicaPodName(n))
					if compareVersions(version, previous) > 0 {
						Expect(replica).NotTo(BeTemporally(">", primary), "replica %d recreated after the primary on an upgrade", n)
					} else {
						Expect(replica).NotTo(BeTemporally("<", primary), "replica %d recreated before the primary on a downgrade", n)
					}
				}
				previous = version

				By("holding every row on both replicas, with no seed")
				repl.waitForPrimaryServing()
				want := count(Default, "localhost")
				Eventually(func(g Gomega) {
					for n := range 2 {
						g.Expect(count(g, repl.replicaHost(n))).To(Equal(want), "replica %d", n)
					}
				}, asyncShipTimeout, 2*time.Second).Should(Succeed())
				Expect(repl.jsonPath(Default, "{.status.replication.seedID}")).To(Equal(seedID))
				expectNoReconcileError(asyncReplicationInstanceName)
			}
		})

		It("should delete the archive directory of a replica scaled away", func() {
			cmd := exec.Command("kubectl", "scale", "instance", asyncReplicationInstanceName, "-n", namespace, "--replicas=1")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				repl.expectStreaming(g, 1, securityDatabase, replicationDatabase)
			}, 3*time.Minute, 2*time.Second).Should(Succeed())

			By("deleting the member scaled away, with its PVC")
			Eventually(func(g Gomega) {
				for _, object := range []string{"statefulset/" + repl.replicaMember(1), "pvc/" + repl.replicaPVC(1)} {
					cmd := exec.Command("kubectl", "get", object, "-n", namespace)
					_, err := utils.Run(cmd)
					g.Expect(err).To(HaveOccurred(), "%s should be gone", object)
				}
			}, 3*time.Minute, 2*time.Second).Should(Succeed())

			// The archive command reads the replica list from the mounted
			// replication Secret, which the kubelet refreshes on its own
			// schedule, and runs only when a segment is archived: commit
			// on every poll.
			repl.waitForPrimaryServing()
			id := 1000
			Eventually(func(g Gomega) {
				id++
				repl.sql(g, "localhost", replicationDatabase, fmt.Sprintf("INSERT INTO MARKER VALUES (%d);\nCOMMIT;", id))
				output, err := primaryLs(asyncReplicationArchive)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(strings.Fields(output)).To(ConsistOf(repl.replicaPodName(0)))
			}, 4*time.Minute, 10*time.Second).Should(Succeed())

			By("still shipping to the remaining replica")
			want := count(Default, "localhost")
			Eventually(func(g Gomega) {
				g.Expect(count(g, repl.replicaHost(0))).To(Equal(want))
			}, asyncShipTimeout, 2*time.Second).Should(Succeed())
		})

		It("should delete the replication volume once scaled to 0", func() {
			cmd := exec.Command("kubectl", "scale", "instance", asyncReplicationInstanceName, "-n", namespace, "--replicas=0")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				for _, object := range []string{
					"pvc/" + replicationPVC, "secret/" + repl.replicationSecret(),
					"statefulset/" + repl.replicaMember(0), "pvc/" + repl.replicaPVC(0),
				} {
					cmd := exec.Command("kubectl", "get", object, "-n", namespace)
					_, err := utils.Run(cmd)
					g.Expect(err).To(HaveOccurred(), "%s should be gone", object)
				}
				g.Expect(repl.jsonPath(g, "{.status.replication}")).To(BeEmpty())
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(repl.jsonPath(g, "{.status.error}")).To(BeEmpty())
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}

// dumpAsyncReplicationState prints what a segment passes through on its
// way from the primary to the replicas, for a failed spec: the Instance's
// status, the primary's replication.conf, replication.log, journal
// directories and the replication volume, each replica's
// replication.conf, replication.log and archive directory, and the NFS
// server's log. Failed archive commands are deliberately not reported by
// the operator (Firebird retries them), so a segment stuck on the primary
// only shows here.
func dumpAsyncReplicationState(repl replicationInstance) {
	run := func(title string, args ...string) {
		output, err := utils.Run(exec.Command("kubectl", args...))
		if err != nil {
			output += "\n(" + err.Error() + ")"
		}
		_, _ = fmt.Fprintf(GinkgoWriter, "--- %s:\n%s\n", title, output)
	}
	inPod := func(title, pod, script string) {
		run(title+" ("+pod+")", "exec", pod, "-n", namespace, "-c", firebirdContainer, "--", "sh", "-c", script)
	}
	run("Instance status", "get", "instance", string(repl), "-n", namespace, "-o", "jsonpath={.status}")
	run("Pods", "get", "pods", "-n", namespace, "-o", "wide")
	inPod("Primary", repl.podName(), "cat /opt/firebird/replication.conf; echo; "+
		"tail -c 20000 /opt/firebird/replication.log; "+
		"echo; ls -laR "+replicationDataPath+".kubebird-journal; timeout 10 ls -laR /var/lib/firebird/replication; "+
		"cat /opt/firebird/kubebird-replication/replicas")
	for n := range 2 {
		inPod("Replica", repl.replicaPodName(n), "cat /opt/firebird/replication.conf; echo; "+
			"tail -c 20000 /opt/firebird/replication.log; echo; timeout 10 ls -laR /var/lib/firebird/replication")
	}
	run("NFS server", "exec", "-n", nfsNamespace, "deploy/nfs-provisioner", "--", "sh", "-c",
		"tail -c 20000 /export/ganesha.log")
}
