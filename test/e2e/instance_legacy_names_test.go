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
	legacyInstanceName = "e2e-legacy"
	legacyPodName      = legacyInstanceName + "-0"
	legacyPrimaryPVC   = legacyInstanceName + "-primary"
	legacyShadowPVC    = legacyInstanceName + "-shadow"
	legacyDatabase     = "legacy.fdb"
	legacyShadowed     = "shadowed.fdb"
)

// instanceLegacyNamesSpecs exercises an Instance created by Kubebird 0.5.0,
// which keeps 0.5.0's names while standalone: the "<name>" StatefulSet,
// pod "<name>-0", on "<name>-primary" and "<name>-shadow". 0.5.0 creates
// "<name>-primary" on its first reconcile, so the spec creates it before
// applying the Instance, the way an operator upgrade finds it: the
// Instance must then be recorded as Legacy, run and provision its
// databases under those names (no member "<name>-0" StatefulSet or
// "<name>-0-data" PVC), and release both PVCs once deleted.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceLegacyNamesSpecs() {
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
    - name: "%s"
      shadow: true
  storage:
    primary:
      size: 1Gi
    shadow:
      size: 1Gi
`, legacyInstanceName, namespace, firebirdVersion, legacyDatabase, legacyShadowed)

	// pvc0 is the "<name>-primary" PVC Kubebird 0.5.0 created.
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
`, legacyPrimaryPVC, namespace, legacyInstanceName)

	get := func(g Gomega, args ...string) string {
		output, err := utils.Run(exec.Command("kubectl", append(append([]string{"get"}, args...), "-n", namespace)...))
		g.Expect(err).NotTo(HaveOccurred())
		return output
	}
	exists := func(kind, name string) bool {
		_, err := utils.Run(exec.Command("kubectl", "get", kind, name, "-n", namespace))
		return err == nil
	}

	Context("Instance created by Kubebird 0.5.0", Ordered, func() {
		AfterAll(func() {
			By("deleting the e2e-legacy Instance")
			_, _ = utils.Run(exec.Command("kubectl", "delete", "instance", legacyInstanceName,
				"-n", namespace, "--ignore-not-found", "--timeout=2m"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "pvc", legacyPrimaryPVC, legacyShadowPVC,
				"-n", namespace, "--ignore-not-found"))
			_, _ = utils.Run(exec.Command("kubectl", "delete", "secret", legacyInstanceName+"-user-sysdba",
				"-n", namespace, "--ignore-not-found"))
		})

		It("should keep 0.5.0's names, recorded as Legacy", func() {
			By("creating the <name>-primary PVC 0.5.0 left, then applying the Instance")
			for _, doc := range []string{pvc0, manifest} {
				cmd := exec.Command("kubectl", "apply", "-f", "-")
				cmd.Stdin = strings.NewReader(doc)
				_, err := utils.Run(cmd)
				Expect(err).NotTo(HaveOccurred())
			}

			By("provisioning both databases on the legacy pod")
			Eventually(func(g Gomega) {
				g.Expect(strings.Fields(get(g, "instance", legacyInstanceName, "-o", "jsonpath={.status.databases[*]}"))).
					To(ConsistOf(legacyDatabase, legacyShadowed))
				g.Expect(get(g, "instance", legacyInstanceName, "-o", "jsonpath={.status.phase}")).To(Equal("Ready"))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())
			expectNoReconcileError(legacyInstanceName)

			By("recording the legacy names in status")
			Expect(get(Default, "instance", legacyInstanceName, "-o", "jsonpath={.status.names} {.status.primaryMember}")).
				To(Equal("Legacy " + legacyInstanceName))

			By("running the <name> StatefulSet on <name>-primary and <name>-shadow, with no member names")
			Expect(get(Default, "pod", legacyPodName, "-o",
				"jsonpath={.spec.volumes[?(@.persistentVolumeClaim)].persistentVolumeClaim.claimName}")).
				To(Equal(legacyPrimaryPVC + " " + legacyShadowPVC))
			Expect(exists("statefulset", legacyInstanceName)).To(BeTrue())
			for _, member := range []string{"statefulset/" + legacyInstanceName + "-0", "pvc/" + legacyInstanceName + "-0-data",
				"pvc/" + legacyInstanceName + "-0-shadow"} {
				kind, name, _ := strings.Cut(member, "/")
				Expect(exists(kind, name)).To(BeFalse(), "%s should not exist", member)
			}
		})

		It("should release <name>-primary and <name>-shadow once deleted", func() {
			_, err := utils.Run(exec.Command("kubectl", "delete", "instance", legacyInstanceName,
				"-n", namespace, "--timeout=3m"))
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				for _, pvc := range []string{legacyPrimaryPVC, legacyShadowPVC} {
					g.Expect(exists("pvc", pvc)).To(BeFalse(), "%s should be released", pvc)
				}
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}
