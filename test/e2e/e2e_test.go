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
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

// namespace where the project is deployed in
const namespace = "kubebird-system"

// serviceAccountName created for the project
const serviceAccountName = "kubebird-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "kubebird-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "kubebird-metrics-binding"

// Labels splitting the suite in two halves, each run by a CI job of its own
// (E2E_LABEL_FILTER, see .github/workflows/test-e2e.yml): "replication ||
// manager" and "!replication".
const (
	// replicationLabel marks every spec group deploying read-only replicas for
	// their own sake, about half of the suite's run time.
	replicationLabel = "replication"

	// managerLabel marks the spec both halves run: it waits for the manager and
	// records its pod's name, which AfterEach reads the logs of.
	managerLabel = "manager"
)

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string

	// Before running the tests, set up the environment by creating the namespace,
	// enforcing the baseline security policy on the namespace, installing CRDs,
	// and deploying the controller.
	//
	// This namespace hosts both the manager and every Instance's Firebird pod, and
	// the latter can't satisfy "restricted" (e.g. RunAsNonRoot): the firebirdsql/firebird
	// image's entrypoint needs root's full DAC override whenever Kubebird sets
	// FIREBIRD_ROOT_PASSWORD, which it always does. See instance_resources.go's
	// mutateStatefulSet for the SecurityContext this pod actually satisfies.
	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the baseline security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=baseline")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with baseline policy")

		By("installing CRDs")
		cmd = exec.Command("make", "install")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
		By("cleaning up the curl pod for metrics")
		cmd := exec.Command("kubectl", "delete", "pod", "curl-metrics", "-n", namespace)
		_, _ = utils.Run(cmd)

		By("undeploying the controller-manager")
		cmd = exec.Command("make", "undeploy")
		_, _ = utils.Run(cmd)

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall")
		_, _ = utils.Run(cmd)

		By("removing manager namespace")
		cmd = exec.Command("kubectl", "delete", "ns", namespace)
		_, _ = utils.Run(cmd)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
			controllerLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching Kubernetes events")
			cmd = exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
			eventsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
			}

			By("Fetching curl-metrics logs")
			cmd = exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
			metricsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n %s", metricsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)
			podDescription, err := utils.Run(cmd)
			if err == nil {
				fmt.Println("Pod description:\n", podDescription)
			} else {
				fmt.Println("Failed to describe controller pod")
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", Label(managerLabel), func() {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				By("getting the name of the controller-manager pod")
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)

				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				g.Expect(podNames).To(HaveLen(1), "expected 1 controller pod running")
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				By("validating the pod's status")
				cmd = exec.Command("kubectl", "get",
					"pods", controllerPodName, "-o", "jsonpath={.status.phase}",
					"-n", namespace,
				)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running"), "Incorrect controller-manager pod status")
			}
			Eventually(verifyControllerUp).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func() {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			cmd := exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
				"--clusterrole=kubebird-metrics-reader",
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			cmd = exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("getting the service account token")
			token, err := serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			Expect(token).NotTo(BeEmpty())

			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"), "Controller pod not ready")
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			curlScript := fmt.Sprintf("for i in $(seq 1 30); do "+
				"curl -v -k -H 'Authorization: Bearer %s' https://%s.%s.svc.cluster.local:8443/metrics "+
				"&& exit 0 || sleep 2; done; exit 1", token, metricsServiceName, namespace)
			cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
				"--namespace", namespace,
				"--image=curlimages/curl:latest",
				"--overrides",
				fmt.Sprintf(`{
					"spec": {
						"containers": [{
							"name": "curl",
							"image": "curlimages/curl:latest",
							"command": ["/bin/sh", "-c"],
							"args": [%q],
							"securityContext": {
								"readOnlyRootFilesystem": true,
								"allowPrivilegeEscalation": false,
								"capabilities": {
									"drop": ["ALL"]
								},
								"runAsNonRoot": true,
								"runAsUser": 1000,
								"seccompProfile": {
									"type": "RuntimeDefault"
								}
							}
						}],
						"serviceAccountName": "%s"
					}
				}`, curlScript, serviceAccountName))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to complete.")
			verifyCurlUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
					"-o", "jsonpath={.status.phase}",
					"-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Succeeded"), "curl pod in wrong status")
			}
			Eventually(verifyCurlUp, 5*time.Minute).Should(Succeed())

			By("getting the metrics by checking curl-metrics logs")
			verifyMetricsAvailable := func(g Gomega) {
				metricsOutput, err := getMetricsOutput()
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve logs from curl pod")
				g.Expect(metricsOutput).NotTo(BeEmpty())
				g.Expect(metricsOutput).To(ContainSubstring("< HTTP/1.1 200 OK"))
			}
			Eventually(verifyMetricsAvailable, 2*time.Minute).Should(Succeed())
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		// instanceLifecycleSpecs (test/e2e/instance_lifecycle_test.go) exercises the
		// Instance CRD end to end: cross-field validation, deployment of
		// the Secret/ConfigMap/Service/StatefulSet, real database
		// provisioning inside the Firebird container, adding a database
		// to a running Instance, live SYSDBA password rotation, and
		// cleanup on deletion.
		instanceLifecycleSpecs()

		// instanceLegacyNamesSpecs (test/e2e/instance_legacy_names_test.go)
		// exercises an Instance created by Kubebird 0.5.0 keeping its names
		// (the "<name>" StatefulSet on "<name>-primary" and "<name>-shadow")
		// while standalone, recorded as Legacy, and releasing them on
		// deletion.
		instanceLegacyNamesSpecs()

		// instanceBackupOrphanSpecs (test/e2e/instance_backup_orphan_test.go) exercises
		// deleting and recreating an Instance under the same name with a
		// changed spec.databases: a database dropped from the new
		// generation is never restored and its backup file is left
		// orphaned, a database kept in both generations is restored from
		// its backup, and a database newly added has no backup to restore
		// from and is created fresh.
		instanceBackupOrphanSpecs()

		// instanceTableRestoreSpecs (test/e2e/instance_table_restore_test.go)
		// exercises that user data, not just the database file's
		// existence, survives repeated delete/recreate cycles: a
		// table created after first provisioning is still there
		// after one backup/restore round, and a second table
		// created after that restore joins the first after a
		// second round.
		instanceTableRestoreSpecs()

		// instanceVersionUpgradeSpecs
		// (test/e2e/instance_version_upgrade_test.go) exercises
		// deleting and recreating an Instance under the same name
		// with spec.version bumped to a new Firebird major version:
		// the backup taken with the old version's gbak restores
		// cleanly under the new version's gbak and server, carrying
		// user data across the upgrade. Run for every major upgrade
		// path, 3 to 4 and 4 to 5.
		instanceVersionUpgradeSpecs("3.0.14", "4.0.3")
		instanceVersionUpgradeSpecs("4.0.3", "5.0.4")

		// instanceInPlaceUpgradeSpecs
		// (test/e2e/instance_inplace_upgrade_test.go) exercises changing
		// spec.version on a live Instance: major upgrades (3 to 4, 4 to
		// 5) back up, release the storage and restore onto the new
		// version, keeping the data and a regular user's login; a move
		// within a major version just restarts the pod; a major
		// downgrade is refused.
		instanceInPlaceUpgradeSpecs()

		// instanceSecurityDatabaseSpecs
		// (test/e2e/instance_security_database_test.go) exercises the
		// security-database-init init container's backup/restore path for
		// the security database's own content: a user created directly in
		// the security database (not the SYSDBA account synced from the
		// Secret) survives deleting and recreating an Instance with
		// a local backup volume configured, restored via gbak
		// from the backup taken before the primary PVC was released.
		instanceSecurityDatabaseSpecs()

		// instanceUserSpecs (test/e2e/instance_users_test.go)
		// exercises regular users in spec.authentication and
		// databases[].owner: generated Secrets, users created in the
		// security database, a database created and, after a
		// delete/recreate, restored as its owner, a rotated password
		// applied without a pod restart, and a removed user deleted.
		instanceUserSpecs()

		// instanceReplicationSpecs
		// (test/e2e/instance_replication_test.go) exercises sync
		// replication (spec.replicas) on Firebird 4.0+: a replica
		// seeded from the primary, streaming rows and DDL through
		// "<name>-ro" and refusing writes, a regular user logging in
		// on it, a second replica seeded when scaled to 2, a database
		// added later seeded to both and dropped from both once
		// removed, and all of it removed once scaled to 0 with
		// kubectl scale.
		instanceReplicationSpecs()

		// instanceLegacyMigrationSpecs
		// (test/e2e/instance_legacy_migration_test.go) exercises
		// enabling replicas on an Instance created by Kubebird 0.5.0:
		// its first replica member seeded and promoted, the legacy
		// StatefulSet and PVCs removed, the replicas seeded from the
		// new primary, and the rows, a new row and a new user reaching
		// them.
		instanceLegacyMigrationSpecs()

		// instanceAsyncReplicationSpecs
		// (test/e2e/instance_replication_async_test.go) exercises
		// async replication on Firebird 4.0+, its journal segments
		// shipped through an RWX volume of the NFS server the suite
		// deploys: a replica seeded, rows reaching it, a restarted
		// replica catching up without a reseed, scaling to 2, a
		// database added and dropped, a scaled-away replica's archive
		// directory deleted, and the replication volume deleted at 0.
		instanceAsyncReplicationSpecs()

		// instanceScheduledBackupSpecs
		// (test/e2e/instance_scheduled_backup_test.go) exercises
		// spec.backup.retention's CronJob-driven scheduled backups:
		// the hourly CronJob and its backup directory get created
		// once the Instance is ready, a manually-triggered run of
		// that CronJob (rather than waiting on its real schedule)
		// backs up the database (not the security database) via
		// fbsvcmgr's remote gbak action and gzips the result
		// (spec.backup.compress), a second run lands next
		// to the first while a backup older than the retention
		// window is pruned, and disabling retention removes the
		// CronJob again.
		instanceScheduledBackupSpecs()

		// instanceScheduledBackupConcurrencySpecs
		// (test/e2e/instance_scheduled_backup_concurrency_test.go)
		// exercises scheduled backups started at the same moment:
		// one Job from every frequency's CronJob plus extra hourly
		// ones, all created together while a writer keeps
		// committing to the database, must all succeed with one
		// distinct backup each, every one of which restores to the
		// database's content.
		instanceScheduledBackupConcurrencySpecs()

		// instanceScheduledBackupIncrementalSpecs
		// (test/e2e/instance_scheduled_backup_incremental_test.go)
		// exercises spec.backup.mode's physical, incremental
		// scheduled backups: a pool's first run takes a level 0
		// nbackup, later runs level 1 ones restoring together with
		// it, and a run after the pool's level 0 expires starts a new
		// pool, deletes the old one and prunes the backup history. Run
		// on every Firebird major version that can prune it.
		instanceScheduledBackupIncrementalSpecs("4.0.3")
		instanceScheduledBackupIncrementalSpecs("5.0.4")

		// instanceS3BackupSpecs (test/e2e/instance_s3_backup_test.go)
		// exercises the s3 backup destination against Silo, deployed
		// into the Kind cluster (see setupSilo): a scheduled backup and
		// the delete-time backup reach the bucket, and, with the backup
		// PVC deleted too, a recreated Instance restores its database
		// and users from the bucket alone.
		instanceS3BackupSpecs()

		// instanceS3StreamingBackupSpecs (same file) exercises an s3
		// destination without a local one: no backup PVC, scheduled
		// and delete-time backups streamed into the bucket, and a
		// recreated Instance restoring from it only once.
		instanceS3StreamingBackupSpecs()

		// instanceS3StreamingLoadSpecs
		// (test/e2e/instance_s3_streaming_load_test.go) streams every
		// frequency's backup to S3 at once, plus extra hourly runs,
		// while a writer keeps committing: no Job fails, the writer
		// never stops, every run gets its own timestamp, and every
		// backup restores to a consistent database.
		instanceS3StreamingLoadSpecs()
	})
})

// serviceAccountToken returns a token for the specified service account in the given namespace.
// It uses the Kubernetes TokenRequest API to generate a token by directly sending a request
// and parsing the resulting token from the API response.
func serviceAccountToken() (string, error) {
	const tokenRequestRawString = `{
		"apiVersion": "authentication.k8s.io/v1",
		"kind": "TokenRequest"
	}`

	By("creating temporary file to store the token request")
	secretName := fmt.Sprintf("%s-token-request", serviceAccountName)
	tokenRequestFile := filepath.Join("/tmp", secretName)
	err := os.WriteFile(tokenRequestFile, []byte(tokenRequestRawString), os.FileMode(0o644))
	if err != nil {
		return "", err
	}

	var out string
	verifyTokenCreation := func(g Gomega) {
		By("executing kubectl command to create the token")
		cmd := exec.Command("kubectl", "create", "--raw", fmt.Sprintf(
			"/api/v1/namespaces/%s/serviceaccounts/%s/token",
			namespace,
			serviceAccountName,
		), "-f", tokenRequestFile)

		output, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred())

		By("parsing the JSON output to extract the token")
		var token tokenRequest
		err = json.Unmarshal(output, &token)
		g.Expect(err).NotTo(HaveOccurred())

		out = token.Status.Token
	}
	Eventually(verifyTokenCreation).Should(Succeed())

	return out, err
}

// getMetricsOutput retrieves and returns the logs from the curl pod used to access the metrics endpoint.
func getMetricsOutput() (string, error) {
	By("getting the curl-metrics logs")
	cmd := exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
	return utils.Run(cmd)
}

// tokenRequest is a simplified representation of the Kubernetes TokenRequest API response,
// containing only the token field that we need to extract.
type tokenRequest struct {
	Status struct {
		Token string `json:"token"`
	} `json:"status"`
}
