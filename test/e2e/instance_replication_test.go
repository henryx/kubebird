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
	replicationDatabase     = "repl.fdb"
	replicationReplicaSTS   = replicationInstanceName + "-replica"
	replicationROService    = replicationInstanceName + "-ro"
)

// replicaPVC returns the data PVC of the n-th replica.
func replicaPVC(n int) string {
	return fmt.Sprintf("data-%s-%d", replicationReplicaSTS, n)
}

// replicaServerAnswers reports whether the n-th replica's Firebird server
// answers on its port: with the image's default security database and no
// FIREBIRD_ROOT_PASSWORD, SYSDBA has no password a client could know, so a
// refused login ("not defined") proves the server is up as well as a
// successful one would.
func replicaServerAnswers(g Gomega, n int) {
	cmd := exec.Command("kubectl", "exec", fmt.Sprintf("%s-%d", replicationReplicaSTS, n), "-n", namespace,
		"-c", firebirdContainer, "--", "fbsvcmgr", "localhost:service_mgr",
		"-user", "SYSDBA", "-password", "unknown", "-info_server_version")
	output, _ := utils.Run(cmd)
	g.Expect(output).NotTo(ContainSubstring("refused"))
	g.Expect(output).To(Or(ContainSubstring("not defined"), ContainSubstring("Server version")))
}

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

// replicationSQL runs sql as SYSDBA against the replicated database
// through the instance's own server.
func replicationSQL(g Gomega, sql string) string {
	password, err := getSecretField(replicationSysdbaSecret, "password")
	g.Expect(err).NotTo(HaveOccurred())
	cmd := exec.Command("kubectl", "exec", "-i", replicationPodName, "-n", namespace, "-c", firebirdContainer,
		"--", "isql", "-q", "-user", "SYSDBA", "-password", password, "localhost:/var/lib/firebird/data/"+replicationDatabase)
	cmd.Stdin = strings.NewReader("SET BAIL ON;\nSET LIST ON;\n" + sql + "\nQUIT;\n")
	output, err := utils.Run(cmd)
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

// instanceReplicationSpecs exercises the primary side of replication
// (spec.replicas) on a real Firebird 4.0+ server, before the replicas
// themselves exist: the security database published by
// security-database-init, the database published through the server, the
// generated replication.conf mounted from its Secret, and everything
// removed again once scaled to 0 through the scale subresource.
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
  replicas: 1
`, replicationInstanceName, namespace, replicationFirebirdVersion, replicationDatabase)
	major, _, _ := strings.Cut(replicationFirebirdVersion, ".")
	securityDatabase := "security" + major + ".fdb"

	Context("Instance replication, primary side", Ordered, func() {
		AfterAll(func() {
			By("deleting the e2e-replication Instance")
			cmd := exec.Command("kubectl", "delete", "instance", replicationInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", replicationPrimaryPVC, replicaPVC(0), replicaPVC(1),
				"-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", replicationSysdbaSecret, "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
		})

		It("should publish the security database and the database", func() {
			By("applying an Instance with one replica")
			cmd := exec.Command("kubectl", "apply", "-f", "-")
			cmd.Stdin = strings.NewReader(manifest)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("recording both as published, with no error")
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(replicationJSONPath(g, "{.status.error}")).To(BeEmpty())
				g.Expect(strings.Fields(replicationJSONPath(g, "{.status.replication.publishedDatabases[*]}"))).
					To(ConsistOf(replicationDatabase, securityDatabase))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("having published the database, new tables included")
			Eventually(func(g Gomega) {
				g.Expect(replicationSQL(g, "SELECT RDB$ACTIVE_FLAG AS ACTIVE, RDB$AUTO_ENABLE AS AUTO FROM RDB$PUBLICATIONS;")).
					To(MatchRegexp(`ACTIVE\s+1\s+AUTO\s+1`))
			}, time.Minute, 2*time.Second).Should(Succeed())
			replicationSQL(Default, "CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;")
			Expect(replicationSQL(Default, "SELECT TRIM(RDB$TABLE_NAME) AS T FROM RDB$PUBLICATION_TABLES;")).
				To(ContainSubstring("MARKER"))

			By("mounting the generated replication.conf, with no block while no replica streams")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "exec", replicationPodName, "-n", namespace, "-c", firebirdContainer,
					"--", "cat", "/opt/firebird/replication.conf")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Generated by Kubebird"))
				g.Expect(output).NotTo(ContainSubstring("database"))
			}, time.Minute, 2*time.Second).Should(Succeed())
			cmd = exec.Command("kubectl", "get", "secret", replicationSecret, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
		})

		It("should run an unseeded replica, out of the read-only Service", func() {
			replicaPod := replicationReplicaSTS + "-0"

			By("running the replica pod, with its server up, but not ready until seeded")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", replicaPod, "-n", namespace,
					"-o", "jsonpath={.status.phase} {.status.containerStatuses[0].ready}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running false"))
				replicaServerAnswers(g, 0)
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("not setting FIREBIRD_ROOT_PASSWORD, and labelling it as a replica")
			cmd := exec.Command("kubectl", "get", "pod", replicaPod, "-n", namespace,
				"-o", "jsonpath={.spec.containers[0].env[*].name} {.metadata.labels.app\\.kubernetes\\.io/component}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).NotTo(ContainSubstring("FIREBIRD_ROOT_PASSWORD"))
			Expect(output).To(HaveSuffix("firebird-replica"))

			By("letting the primary reach its security database remotely")
			cmd = exec.Command("kubectl", "exec", replicaPod, "-n", namespace, "-c", firebirdContainer,
				"--", "cat", "/opt/firebird/databases.conf")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("RemoteAccess = true"))

			By("giving it its own data PVC, and the headless and read-only Services")
			cmd = exec.Command("kubectl", "get", "pvc", replicaPVC(0), "-n", namespace, "-o", "jsonpath={.status.phase}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("Bound"))
			cmd = exec.Command("kubectl", "get", "service", replicationReplicaSTS, "-n", namespace, "-o", "jsonpath={.spec.clusterIP}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(Equal("None"))
			cmd = exec.Command("kubectl", "get", "endpointslices", "-n", namespace,
				"-l", "kubernetes.io/service-name="+replicationROService, "-o", "jsonpath={.items[*].endpoints[*].conditions.ready}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).NotTo(ContainSubstring("true"), "an unseeded replica must not serve clients")

			By("reporting it Pending, with no replica streaming")
			Eventually(func(g Gomega) {
				g.Expect(replicationJSONPath(g, "{.status.replication.replicas[*].name} {.status.replication.replicas[*].state}")).
					To(Equal(replicaPod + " Pending"))
				g.Expect(replicationJSONPath(g, "{.status.replicas}")).To(Equal("0"))
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should add a replica when scaled to 2", func() {
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=2")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				replicaServerAnswers(g, 1)
				g.Expect(strings.Fields(replicationJSONPath(g, "{.status.replication.replicas[*].state}"))).
					To(Equal([]string{"Pending", "Pending"}))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should drop the replication setup once scaled to 0", func() {
			startTime := replicationPodField(Default, "{.status.startTime}")

			By("scaling the Instance to 0 replicas through the scale subresource")
			cmd := exec.Command("kubectl", "scale", "instance", replicationInstanceName, "-n", namespace, "--replicas=0")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("deleting the replication Secret and status, and restarting the pod without replication.conf")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "secret", replicationSecret, "-n", namespace)
				_, err := utils.Run(cmd)
				g.Expect(err).To(HaveOccurred(), "the replication Secret should be gone")
				g.Expect(replicationJSONPath(g, "{.status.replication}")).To(BeEmpty())
				g.Expect(replicationPodField(g, "{.status.startTime}")).NotTo(Equal(startTime))
				g.Expect(replicationPodField(g, "{.spec.volumes[*].name}")).NotTo(ContainSubstring("replication"))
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
