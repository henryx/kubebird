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
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

const firebirdContainer = "firebird"

// firebirdVersion is the Firebird version (the firebirdsql/firebird image
// tag) the e2e specs deploy, from the FIREBIRD_VERSION environment
// variable, e.g. "FIREBIRD_VERSION=5.0.4 make test-e2e"; defaults to
// 3.0.14. Specs testing a specific version, or a move between versions
// (instanceVersionUpgradeSpecs, instanceScheduledBackupIncrementalSpecs),
// pick their own instead.
var firebirdVersion = func() string {
	if v := os.Getenv("FIREBIRD_VERSION"); v != "" {
		return v
	}
	return "3.0.14"
}()

// securityDatabaseFile returns the file name of firebirdVersion's security
// database with the given extension, e.g. "security3.fdb" for 3.0.14 or
// "security5.fbk" for a backup of 5.0.4's (see securityDatabasePath in
// internal/controller).
func securityDatabaseFile(ext string) string {
	major, _, _ := strings.Cut(firebirdVersion, ".")
	return "security" + major + ext
}

// backupBaseDir is the backup volume's fixed subdirectory for an instance's
// own backups (see instanceBackupDir in internal/controller), replacing
// what a per-instance-name subdirectory would say — the backup PVC name
// itself already identifies the instance.
const backupBaseDir = "base"

// getSecretField returns the decoded value of a key in a Secret's data.
func getSecretField(secretName, key string) (string, error) {
	cmd := exec.Command("kubectl", "get", "secret", secretName, "-n", namespace,
		"-o", fmt.Sprintf("jsonpath={.data.%s}", key))
	output, err := utils.Run(cmd)
	if err != nil {
		return "", err
	}
	decoded, err := base64.StdEncoding.DecodeString(output)
	if err != nil {
		return "", err
	}
	return string(decoded), nil
}

// verifyBackupFiles spins up a throwaway Pod mounting pvcName to confirm
// each of files actually exists on it, then removes the pod. Used to prove
// backupDatabases's gbak backup actually ran, rather than just checking
// the backup PVC survived.
func verifyBackupFiles(pvcName string, files ...string) {
	checks := make([]string, len(files))
	for i, f := range files {
		checks[i] = fmt.Sprintf("test -f /backup/%s", f)
	}
	runVerifyBackupPod(pvcName, strings.Join(checks, " && "))
}

// verifyBackupFileMissing is the mirror of verifyBackupFiles: it confirms
// file does NOT exist on pvcName. Used to prove a database dropped from
// spec.databases before an Instance was ever deleted again has no backup
// file written for it.
func verifyBackupFileMissing(pvcName, file string) {
	runVerifyBackupPod(pvcName, fmt.Sprintf("! test -f /backup/%s", file))
}

// runVerifyBackupPod spins up a throwaway Pod mounting pvcName at /backup,
// runs script inside it, and removes the pod once it succeeds.
func runVerifyBackupPod(pvcName, script string) {
	cmd := exec.Command("kubectl", "run", "verify-backup", "--restart=Never",
		"--namespace", namespace,
		"--image=busybox",
		"--overrides",
		fmt.Sprintf(`{
			"spec": {
				"containers": [{
					"name": "verify",
					"image": "busybox",
					"command": ["sh", "-c", "%s"],
					"volumeMounts": [{"name": "backup", "mountPath": "/backup"}]
				}],
				"volumes": [{"name": "backup", "persistentVolumeClaim": {"claimName": "%s"}}]
			}
		}`, script, pvcName))
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred(), "failed to create verify-backup pod")
	defer func() {
		cmd := exec.Command("kubectl", "delete", "pod", "verify-backup", "-n", namespace, "--ignore-not-found")
		_, _ = utils.Run(cmd)
	}()

	Eventually(func(g Gomega) {
		cmd := exec.Command("kubectl", "get", "pod", "verify-backup", "-n", namespace,
			"-o", "jsonpath={.status.phase}")
		output, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(output).To(Equal("Succeeded"))
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

// expectFirebirdVersionLabel waits for Kubebird to detect the version the
// running Firebird server reports and to record it both in
// status.firebirdVersion and in the kubebird.github.io/firebird-version
// label on the server pod itself, its StatefulSet, Service, aliases
// ConfigMap, primary and backup PVCs and SYSDBA Secret, plus any
// extraObjects (e.g. "pvc/<name>-shadow") the Instance under test also has.
func expectFirebirdVersionLabel(instanceName, podName, version string, extraObjects ...string) {
	const labelPath = `jsonpath={.metadata.labels.kubebird\.github\.io/firebird-version}`
	Eventually(func(g Gomega) {
		cmd := exec.Command("kubectl", "get", "instance", instanceName, "-n", namespace,
			"-o", "jsonpath={.status.firebirdVersion}")
		output, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(output).To(Equal(version))

		for _, obj := range append([]string{
			"pod/" + podName,
			"statefulset/" + instanceName,
			"service/" + instanceName,
			"configmap/" + instanceName + "-aliases",
			"pvc/" + instanceName + "-primary",
			"pvc/" + instanceName + "-backup",
			"secret/" + instanceName + "-user-sysdba",
		}, extraObjects...) {
			cmd := exec.Command("kubectl", "get", obj, "-n", namespace, "-o", labelPath)
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal(version), "label on %s", obj)
		}
	}, 3*time.Minute, 2*time.Second).Should(Succeed())
}

// expectNoReconcileError waits for the Instance's status.error to be
// empty. It's written along with whatever a spec waits for first (e.g.
// status.databases) and by later reconciles, which can record a transient
// error (an optimistic-concurrency conflict, a step that fails once and
// recovers) right after, so a single read is racy: CI failed that way.
func expectNoReconcileError(instance string) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		cmd := exec.Command("kubectl", "get", "instance", instance, "-n", namespace, "-o", "jsonpath={.status.error}")
		output, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(output).To(BeEmpty())
	}, 2*time.Minute, 2*time.Second).Should(Succeed())
}

// expectNoActiveJobs asserts that cronJob has no Job running. A real tick of
// an hourly CronJob can fire while a spec runs (e.g. an Instance created at
// 23:59:43 gets one at 00:00:00), so specs that count a frequency's backups
// wait for it to finish, through this inside an Eventually, and then accept
// its backup next to their own manual runs'.
func expectNoActiveJobs(g Gomega, cronJob string) {
	cmd := exec.Command("kubectl", "get", "cronjob", cronJob, "-n", namespace, "-o", "jsonpath={.status.active}")
	output, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(strings.TrimSpace(output)).To(BeEmpty(), "a Job of %s is still running", cronJob)
}

// waitPastHourlyTick sleeps past the next full hour (UTC, when hourly
// CronJobs fire) when it's less than window away, so specs whose assertions
// depend on every backup run being their own (e.g. incremental pools) don't
// share their hourly CronJob with a real tick. window must cover everything
// from creating the CronJob to the last assertion.
func waitPastHourlyTick(window time.Duration) {
	now := time.Now().UTC()
	next := now.Truncate(time.Hour).Add(time.Hour)
	if next.Sub(now) >= window {
		return
	}
	// A CronJob created after the tick doesn't run the missed schedule.
	until := next.Add(30 * time.Second)
	By(fmt.Sprintf("waiting until %s, past the hourly CronJob tick", until.Format(time.TimeOnly)))
	time.Sleep(until.Sub(now))
}
