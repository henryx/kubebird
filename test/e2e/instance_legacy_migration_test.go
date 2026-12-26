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
	"fmt"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

const (
	migrationInstanceName = "e2e-migration"
	migrationLegacyPod    = migrationInstanceName + "-0"
	migrationPrimaryPVC   = migrationInstanceName + "-primary"
	migrationShadowPVC    = migrationInstanceName + "-shadow"
	migrationShadowed     = "shadowed.fdb"
)

// instanceLegacyMigrationSpecs exercises enabling replicas on an Instance
// created by Kubebird 0.5.0 (see instanceLegacyNamesSpecs for how the spec
// makes one): the first replica member, "<name>-0", is seeded from the
// legacy primary and promoted, the legacy "<name>" StatefulSet removed and
// "<name>-primary" and "<name>-shadow" released, and the replicas seeded
// from the new primary as "<name>-1" and "<name>-2". Rows written before
// must survive, and the new primary must take writes (a row, and a user in
// its promoted security database) that reach both replicas. Firebird 4.0+,
// like every replication spec.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceLegacyMigrationSpecs() {
	repl := replicationInstance(migrationInstanceName)
	major, _, _ := strings.Cut(replicationFirebirdVersion, ".")
	securityDatabase := "security" + major + ".fdb"
	manifest := func(replicas int) string {
		return fmt.Sprintf(`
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
    - name: "%s"
      shadow: true
  storage:
    primary:
      size: 1Gi
    shadow:
      size: 1Gi
  replicas: %d
`, migrationInstanceName, namespace, replicationFirebirdVersion, replicationDatabase, migrationShadowed, replicas)
	}
	pvc0 := fmt.Sprintf(`
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: %s
  namespace: %s
  labels:
    kubebird.github.io/instance: %s
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 1Gi
`, migrationPrimaryPVC, namespace, migrationInstanceName)

	apply := func(doc string) {
		cmd := exec.Command("kubectl", "apply", "-f", "-")
		cmd.Stdin = strings.NewReader(doc)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred())
	}
	exists := func(kind, name string) bool {
		_, err := utils.Run(exec.Command("kubectl", "get", kind, name, "-n", namespace))
		return err == nil
	}
	// legacySQL runs sql as SYSDBA in the legacy primary's pod.
	legacySQL := func(g Gomega, sql string) string {
		password, err := getSecretField(repl.sysdbaSecret(), "password")
		g.Expect(err).NotTo(HaveOccurred())
		cmd := exec.Command("kubectl", "exec", "-i", migrationLegacyPod, "-n", namespace, "-c", firebirdContainer,
			"--", "isql", "-q", "-user", "SYSDBA", "-password", password, "localhost:"+replicationDataPath+replicationDatabase)
		cmd.Stdin = strings.NewReader("SET BAIL ON;\nSET LIST ON;\n" + sql + "\nQUIT;\n")
		output, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		return output
	}

	Context("Instance replication from Kubebird 0.5.0's names", Ordered, Label(replicationLabel), func() {
		AfterAll(func() {
			By("deleting the e2e-migration Instance")
			_, _ = utils.Run(exec.Command("kubectl", "delete", "instance", migrationInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "pvc", migrationPrimaryPVC, migrationShadowPVC,
				migrationInstanceName+"-0-data", migrationInstanceName+"-0-shadow",
				repl.replicaPVC(0), repl.replicaPVC(1), repl.replicaShadowPVC(0), repl.replicaShadowPVC(1),
				"-n", namespace, "--ignore-not-found"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "secret", repl.sysdbaSecret(),
				"-n", namespace, "--ignore-not-found"))
		})

		It("should run with 0.5.0's names, holding rows", func() {
			By("creating the <name>-primary PVC 0.5.0 left, then applying the Instance without replicas")
			apply(pvc0)
			apply(manifest(0))
			Eventually(func(g Gomega) {
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(strings.Fields(repl.jsonPath(g, "{.status.databases[*]}"))).
					To(ConsistOf(replicationDatabase, migrationShadowed))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
			expectNoReconcileError(migrationInstanceName)
			Expect(repl.jsonPath(Default, "{.status.names} {.status.primaryMember}")).
				To(Equal("Legacy " + migrationInstanceName))

			By("writing rows on the legacy primary")
			Eventually(func(g Gomega) {
				legacySQL(g, "CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (1);\nCOMMIT;")
			}, time.Minute, 2*time.Second).Should(Succeed())
		})

		It("should move onto member names when replicas are enabled", func() {
			apply(manifest(2))

			By("promoting the first replica member and seeding both replicas from it")
			Eventually(func(g Gomega) {
				g.Expect(repl.jsonPath(g, "{.status.names} {.status.primaryMember}")).
					To(Equal("Members " + migrationInstanceName + "-0"))
				repl.expectStreaming(g, 2, securityDatabase, replicationDatabase, migrationShadowed)
				g.Expect(repl.jsonPath(g, "{.status.phase}")).To(Equal("Ready"))
				g.Expect(repl.jsonPath(g, "{.status.replication.promotion}")).To(BeEmpty())
			}, 2*replicationSeedTimeout, 2*time.Second).Should(Succeed())
			expectNoReconcileError(migrationInstanceName)

			By("removing the legacy StatefulSet and releasing <name>-primary and <name>-shadow")
			Eventually(func(g Gomega) {
				g.Expect(exists("statefulset", migrationInstanceName)).To(BeFalse())
				g.Expect(exists("pvc", migrationPrimaryPVC)).To(BeFalse())
				g.Expect(exists("pvc", migrationShadowPVC)).To(BeFalse())
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
			Expect(repl.podField(Default, "{.spec.volumes[?(@.name=='primary')].persistentVolumeClaim.claimName}")).
				To(Equal(migrationInstanceName + "-0-data"))

			By("keeping the rows, writable on the new primary, with its own shadow")
			repl.waitForPrimaryServing()
			Expect(repl.sql(Default, "localhost", replicationDatabase,
				"SELECT MON$REPLICA_MODE AS MODE_ FROM MON$DATABASE;\nSELECT COUNT(*) AS ROWS_ FROM MARKER;")).
				To(SatisfyAll(MatchRegexp(`MODE_\s+0`), MatchRegexp(`ROWS_\s+1`)))
			Expect(repl.sql(Default, "localhost", migrationShadowed,
				"SELECT TRIM(RDB$FILE_NAME) AS SHADOW_FILE FROM RDB$FILES WHERE RDB$SHADOW_NUMBER = 1;")).
				To(ContainSubstring("/var/lib/firebird/shadow/" + migrationShadowed))
			repl.sql(Default, "localhost", replicationDatabase, "INSERT INTO MARKER VALUES (2);\nCOMMIT;")

			By("taking a new user in the promoted security database")
			repl.sql(Default, "localhost", replicationDatabase, "CREATE USER MIGRATED PASSWORD 'migrated1';\nCOMMIT;")

			By("replicating the row and the user to both replicas")
			for n := range 2 {
				Eventually(func(g Gomega) {
					g.Expect(repl.sql(g, repl.replicaHost(n), replicationDatabase, "SELECT COUNT(*) AS ROWS_ FROM MARKER;")).
						To(MatchRegexp(`ROWS_\s+2`))
					cmd := exec.Command("kubectl", "exec", "-i", repl.podName(), "-n", namespace, "-c", firebirdContainer,
						"--", "isql", "-q", "-user", "MIGRATED", "-password", "migrated1",
						repl.replicaHost(n)+":"+replicationDataPath+replicationDatabase)
					cmd.Stdin = strings.NewReader("SELECT 1 FROM RDB$DATABASE;\nQUIT;\n")
					_, err := utils.Run(cmd)
					g.Expect(err).NotTo(HaveOccurred(), "the new user logs in on replica %d", n)
				}, 2*time.Minute, 2*time.Second).Should(Succeed())
				repl.expectReplicaShadow(n, migrationShadowed)
			}
		})

		It("should release every member's storage once deleted", func() {
			_, err := utils.Run(exec.Command("kubectl", "delete", "instance", migrationInstanceName,
				"-n", namespace, "--timeout=3m"))
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				for _, pvc := range []string{migrationInstanceName + "-0-data", migrationInstanceName + "-0-shadow",
					repl.replicaPVC(0), repl.replicaPVC(1), repl.replicaShadowPVC(0), repl.replicaShadowPVC(1)} {
					g.Expect(exists("pvc", pvc)).To(BeFalse(), "%s should be released", pvc)
				}
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}
