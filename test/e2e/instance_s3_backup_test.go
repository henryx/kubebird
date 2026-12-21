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
	"os/exec"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/henryx/kubebird/test/utils"
)

const (
	s3InstanceName     = "e2e-s3-backup"
	s3PodName          = s3InstanceName + "-0-0"
	s3DatabaseName     = "s3.fdb"
	s3UserKey          = "s3User"
	s3UserSecret       = s3InstanceName + "-user-s3user"
	s3SysdbaSecret     = s3InstanceName + "-user-sysdba"
	s3CredentialSecret = s3InstanceName + "-s3-credentials"
	s3PrimaryPVC       = s3InstanceName + "-0-data"
	s3BackupPVC        = s3InstanceName + "-backup"
	s3CronJob          = s3InstanceName + "-backup-hour"
	s3Bucket           = "kubebird-e2e"
	s3CLIPod           = "e2e-s3-aws-check"

	// s3CLIImage must match the operator's default AWS CLI image
	// (defaultAWSCLIImage in internal/controller).
	s3CLIImage = "amazon/aws-cli:2.42.6"

	// s3VersionMetadata is the object metadata recording the Firebird
	// version of a backup (firebirdVersionMetadata in internal/controller),
	// as the AWS CLI reports it.
	s3VersionMetadata = "firebird-version"
)

// s3InstancePrefix returns the S3 URI of instance's backups in Silo.
func s3InstancePrefix(instance string) string {
	return fmt.Sprintf("s3://%s/%s/%s", s3Bucket, namespace, instance)
}

// s3CLIEnv returns the environment pointing the AWS CLI at Silo with
// instance's "<instance>-s3-credentials" Secret, the same way Kubebird's
// own AWS CLI containers get it.
func s3CLIEnv(instance string) []corev1.EnvVar {
	credentials := instance + "-s3-credentials"
	fromSecret := func(key string) *corev1.EnvVarSource {
		return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: credentials},
			Key:                  key,
		}}
	}
	return []corev1.EnvVar{
		{Name: "AWS_ENDPOINT_URL", Value: siloEndpoint},
		{Name: "AWS_DEFAULT_REGION", Value: "us-east-1"},
		{Name: "AWS_PAGER", Value: ""},
		{Name: "AWS_ACCESS_KEY_ID", ValueFrom: fromSecret("AWS_ACCESS_KEY_ID")},
		{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: fromSecret("AWS_SECRET_ACCESS_KEY")},
	}
}

// s3CLI runs script in a throwaway Pod of the AWS CLI image pointed at
// Silo with instance's S3 credentials (see s3CLIEnv), and returns its
// output once it exits.
func s3CLI(instance, script string) (string, error) {
	overrides, err := json.Marshal(map[string]any{
		"spec": corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:    "aws",
				Image:   s3CLIImage,
				Command: []string{"sh", "-c", "set -e\n" + script},
				Env:     s3CLIEnv(instance),
			}},
		},
	})
	if err != nil {
		return "", err
	}
	cmd := exec.Command("kubectl", "run", s3CLIPod, "--restart=Never", "-n", namespace,
		"--image="+s3CLIImage, "--overrides", string(overrides))
	if _, err := utils.Run(cmd); err != nil {
		return "", err
	}
	defer func() {
		cmd := exec.Command("kubectl", "delete", "pod", s3CLIPod, "-n", namespace, "--ignore-not-found")
		_, _ = utils.Run(cmd)
	}()

	var phase string
	deadline := time.Now().Add(3 * time.Minute)
	for phase != string(corev1.PodSucceeded) && phase != string(corev1.PodFailed) {
		if time.Now().After(deadline) {
			return "", fmt.Errorf("AWS CLI script didn't finish in time (phase %q)", phase)
		}
		time.Sleep(2 * time.Second)
		cmd := exec.Command("kubectl", "get", "pod", s3CLIPod, "-n", namespace, "-o", "jsonpath={.status.phase}")
		if phase, err = utils.Run(cmd); err != nil {
			return "", err
		}
	}
	cmd = exec.Command("kubectl", "logs", s3CLIPod, "-n", namespace)
	output, err := utils.Run(cmd)
	if err != nil {
		return "", err
	}
	if phase == string(corev1.PodFailed) {
		return output, fmt.Errorf("AWS CLI script failed: %s", output)
	}
	return output, nil
}

// s3Object is an object under an Instance's prefix.
type s3Object struct {
	// Key is the object's key relative to the Instance's prefix, e.g.
	// "hour/s3-20261128T000000Z.fbk".
	Key     string
	Size    int64
	Version string
}

// s3ObjectsFor lists every object under instance's prefix in dir (e.g.
// "hour" or "base"), with its size and Firebird version metadata, sorted by
// key.
func s3ObjectsFor(instance, dir string) ([]s3Object, error) {
	keyPrefix := fmt.Sprintf("%s/%s/%s/", namespace, instance, dir)
	output, err := s3CLI(instance, fmt.Sprintf(`LIST=$(aws s3api list-objects-v2 --bucket %[1]q --prefix %[2]q \
	--query 'Contents[].Key' --output text)
for KEY in $LIST; do
	[ "$KEY" != None ] || continue
	printf 'OBJECT %%s ' "$KEY"
	aws s3api head-object --bucket %[1]q --key "$KEY" --output json | tr -d '\n'
	echo
done
`, s3Bucket, keyPrefix))
	if err != nil {
		return nil, err
	}
	var objects []s3Object
	for line := range strings.SplitSeq(output, "\n") {
		if !strings.HasPrefix(line, "OBJECT ") {
			continue
		}
		key, head, _ := strings.Cut(strings.TrimPrefix(line, "OBJECT "), " ")
		var parsed struct {
			ContentLength int64             `json:"ContentLength"`
			Metadata      map[string]string `json:"Metadata"`
		}
		if err := json.Unmarshal([]byte(head), &parsed); err != nil {
			return nil, fmt.Errorf("unexpected head-object output %q: %w", head, err)
		}
		objects = append(objects, s3Object{
			Key:     dir + "/" + strings.TrimPrefix(key, keyPrefix),
			Size:    parsed.ContentLength,
			Version: parsed.Metadata[s3VersionMetadata],
		})
	}
	slices.SortFunc(objects, func(a, b s3Object) int { return strings.Compare(a.Key, b.Key) })
	return objects, nil
}

// s3Keys returns the keys of objects.
func s3Keys(objects []s3Object) []string {
	keys := make([]string, len(objects))
	for i, o := range objects {
		keys[i] = o.Key
	}
	return keys
}

// s3PlantFor uploads a small object at key under instance's prefix.
func s3PlantFor(instance, key string) error {
	_, err := s3CLI(instance,
		fmt.Sprintf("echo old | aws s3 cp --only-show-errors - %q\n", s3InstancePrefix(instance)+"/"+key))
	return err
}

// applyS3Manifest applies the Instance manifest.
func applyS3Manifest(manifest string) {
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	_, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
}

// s3Login connects to the e2e-s3-backup Instance's database through its
// own server as user, returning isql's output.
func s3Login(user, password, sql string) (string, error) {
	return s3LoginTo(s3InstanceName, user, password, sql)
}

// s3LoginTo connects to instance's s3DatabaseName database through its own
// server as user, returning isql's output.
func s3LoginTo(instance, user, password, sql string) (string, error) {
	cmd := exec.Command("kubectl", "exec", "-i", instance+"-0-0", "-n", namespace, "-c", firebirdContainer,
		"--", "isql", "-q", "-user", user, "-password", password, "localhost:/var/lib/firebird/data/"+s3DatabaseName)
	cmd.Stdin = strings.NewReader("SET BAIL ON;\nSET LIST ON;\n" + sql + "\nQUIT;\n")
	return utils.Run(cmd)
}

// waitForS3Instance waits until the e2e-s3-backup Instance has its
// database and user, without a reconcile error.
func waitForS3Instance() {
	waitForS3InstanceNamed(s3InstanceName)
}

// waitForS3InstanceNamed waits until instance has its s3DatabaseName
// database and s3UserKey user, without a reconcile error.
func waitForS3InstanceNamed(instance string) {
	waitForS3InstanceDatabases(instance, s3DatabaseName)
}

// waitForS3InstanceDatabases waits until instance has databases (its
// status.databases, space-separated) and its s3UserKey user, without a
// reconcile error.
func waitForS3InstanceDatabases(instance, databases string) {
	Eventually(func(g Gomega) {
		for path, want := range map[string]string{
			"{.status.databases[*]}":  databases,
			"{.status.users[*].name}": s3UserKey,
			"{.status.phase}":         "Ready",
			"{.status.error}":         "",
		} {
			cmd := exec.Command("kubectl", "get", "instance", instance, "-n", namespace, "-o", "jsonpath="+path)
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal(want), path)
		}
	}, 6*time.Minute, 2*time.Second).Should(Succeed())
}

// instanceS3BackupSpecs exercises the s3 backup destination against Silo,
// the S3-compatible object store the suite deploys into the Kind cluster
// (see setupSilo): a scheduled backup Job uploads its backup into the
// bucket and prunes an expired one, deleting the Instance uploads the
// delete-time backup, and, after the backup PVC is deleted too, a recreated
// Instance restores its database and users from the bucket alone.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceS3BackupSpecs() {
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
      owner: %s
  storage:
    primary:
      size: 1Gi
  authentication:
    %s: {}
  backup:
    enabled: true
    destinations:
      - local:
          storage:
            size: 1Gi
      - s3:
          endpoint: %s
          bucket: %s
          forcePathStyle: true
          credentials:
            secretRef: %s
    retention:
      hour: "2h"
`, s3InstanceName, namespace, firebirdVersion, s3DatabaseName, s3UserKey, s3UserKey, siloEndpoint, s3Bucket,
		s3CredentialSecret)

	Context("Instance s3 backup destination", Ordered, func() {
		BeforeAll(func() {
			By("creating the S3 credentials Secret")
			cmd := exec.Command("kubectl", "create", "secret", "generic", s3CredentialSecret, "-n", namespace,
				"--from-literal=AWS_ACCESS_KEY_ID="+siloAccessKey,
				"--from-literal=AWS_SECRET_ACCESS_KEY="+siloSecretKey)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
		})

		AfterAll(func() {
			By("deleting the e2e-s3-backup Instance, its PVCs and Secrets")
			cmd := exec.Command("kubectl", "delete", "instance", s3InstanceName, "-n", namespace,
				"--ignore-not-found", "--timeout=3m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", s3PrimaryPVC, s3BackupPVC, "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", s3SysdbaSecret, s3UserSecret,
				s3CredentialSecret, "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
		})

		It("should upload a scheduled backup into the bucket", func() {
			By("applying the Instance CR")
			applyS3Manifest(manifest)
			waitForS3Instance()

			By("planting an hourly backup older than the 2h retention")
			err := s3PlantFor(s3InstanceName, "hour/s3-20000101T000000Z.fbk")
			Expect(err).NotTo(HaveOccurred())

			By("running the hourly CronJob's backup and upload")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "cronjob", s3CronJob, "-n", namespace,
					"-o", "jsonpath={.spec.jobTemplate.spec.template.spec.containers[*].name}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("upload"))
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
			const manualJob = s3CronJob + "-manual"
			cmd := exec.Command("kubectl", "create", "job", manualJob, "--from=cronjob/"+s3CronJob, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			defer func() {
				cmd := exec.Command("kubectl", "delete", "job", manualJob, "-n", namespace, "--ignore-not-found")
				_, _ = utils.Run(cmd)
			}()
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "job", manualJob, "-n", namespace, "-o", "jsonpath={.status.succeeded}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("1"))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("pruning the expired backup, keeping only new ones, with the Firebird version recorded")
			// More than one when the CronJob's own hourly tick ran meanwhile.
			Eventually(func(g Gomega) {
				expectNoActiveJobs(g, s3CronJob)
				objects, err := s3ObjectsFor(s3InstanceName, hourlyFrequency)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(objects).NotTo(BeEmpty())
				for _, object := range objects {
					g.Expect(object.Key).To(MatchRegexp(`^hour/s3-[0-9]{8}T[0-9]{6}Z\.fbk$`))
					g.Expect(object.Key).NotTo(Equal("hour/s3-20000101T000000Z.fbk"))
					g.Expect(object.Version).To(Equal(firebirdVersion))
				}
			}, 3*time.Minute, 5*time.Second).Should(Succeed())
		})

		It("should upload the delete-time backup", func() {
			password, err := getSecretField(s3UserSecret, "password")
			Expect(err).NotTo(HaveOccurred())

			By("creating a marker table as the regular user, the database's owner")
			_, err = s3Login(s3UserKey, password,
				"CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (42);\nCOMMIT;")
			Expect(err).NotTo(HaveOccurred())

			By("deleting the Instance")
			cmd := exec.Command("kubectl", "delete", "instance", s3InstanceName, "-n", namespace, "--timeout=5m")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("finding the database and the security database in the bucket's base directory")
			objects, err := s3ObjectsFor(s3InstanceName, "base")
			Expect(err).NotTo(HaveOccurred())
			Expect(s3Keys(objects)).To(ConsistOf("base/s3.fbk", "base/"+securityDatabaseFile(".fbk")))
		})

		It("should restore the database and the users from the bucket when the backup PVC is gone", func() {
			By("deleting the backup PVC too")
			cmd := exec.Command("kubectl", "delete", "pvc", s3BackupPVC, "-n", namespace, "--timeout=2m")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pvc", s3PrimaryPVC, s3BackupPVC, "-n", namespace,
					"-o", "name", "--ignore-not-found")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(BeEmpty())
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("re-applying the identical Instance CR")
			applyS3Manifest(manifest)
			waitForS3Instance()

			By("having restored the backup volume from the bucket")
			cmd = exec.Command("kubectl", "logs", s3PodName, "-n", namespace, "-c", "backup-restore")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("Restoring the backups from S3"))

			By("finding the marker row as the regular user, with its retained Secret's password")
			password, err := getSecretField(s3UserSecret, "password")
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				output, err := s3Login(s3UserKey, password, "SELECT ID FROM MARKER;")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("42"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())
		})
	})
}

const (
	s3StreamingInstanceName = "e2e-s3-streaming"
	s3StreamingPodName      = s3StreamingInstanceName + "-0-0"
	s3StreamingCronJob      = s3StreamingInstanceName + "-backup-hour"
	s3StreamingCredentials  = s3StreamingInstanceName + "-s3-credentials"

	// s3RestoredMarker must match the operator's own (s3RestoredMarker in
	// internal/controller).
	s3RestoredMarker = "/var/lib/firebird/data/.kubebird-s3-restored"

	// s3StreamingOtherDatabase is the database the streaming Instance is
	// recreated with before s3DatabaseName is added back.
	s3StreamingOtherDatabase = "other.fdb"
)

// s3StreamingRestoreLogs returns the logs of the streaming Instance's
// backup-restore init container.
func s3StreamingRestoreLogs() string {
	cmd := exec.Command("kubectl", "logs", s3StreamingPodName, "-n", namespace, "-c", "backup-restore")
	output, err := utils.Run(cmd)
	Expect(err).NotTo(HaveOccurred())
	return output
}

// s3StreamingFileExists reports whether file exists in the streaming
// Instance's firebird container.
func s3StreamingFileExists(file string) bool {
	cmd := exec.Command("kubectl", "exec", s3StreamingPodName, "-n", namespace, "-c", firebirdContainer,
		"--", "test", "-e", file)
	_, err := utils.Run(cmd)
	return err == nil
}

// instanceS3StreamingBackupSpecs exercises an s3 destination without a
// local one, against the same Silo as instanceS3BackupSpecs: no backup PVC
// is ever created, a scheduled backup Job streams one object per database
// into the bucket and prunes an expired one, deleting the Instance streams
// the delete-time backup, and a recreated Instance with another database
// restores the users from the bucket;
// adding the backed-up database back restarts the pod, which restores it,
// and a later restart doesn't restore again.
//
// It must be called from inside the "Manager" Ordered Describe in
// e2e_test.go, before that Describe's AfterAll tears down the manager.
func instanceS3StreamingBackupSpecs() {
	s3Database := fmt.Sprintf(`
    - name: "%s"
      owner: %s`, s3DatabaseName, s3UserKey)
	lateDatabase := fmt.Sprintf(`
    - name: "%s"`, s3StreamingOtherDatabase)
	streamingManifest := func(databases string) string {
		return fmt.Sprintf(`
apiVersion: kubebird.github.io/v1
kind: Instance
metadata:
  name: %s
  namespace: %s
spec:
  image: firebirdsql/firebird
  version: %s
  databases:%s
  storage:
    primary:
      size: 1Gi
  authentication:
    %s: {}
  backup:
    enabled: true
    destinations:
      - s3:
          endpoint: %s
          bucket: %s
          forcePathStyle: true
          credentials:
            secretRef: %s
    retention:
      hour: "2h"
`, s3StreamingInstanceName, namespace, firebirdVersion, databases, s3UserKey, siloEndpoint, s3Bucket,
			s3StreamingCredentials)
	}
	manifest := streamingManifest(s3Database)
	userSecret := s3StreamingInstanceName + "-user-s3user"

	Context("Instance s3 destination without a local one", Ordered, func() {
		BeforeAll(func() {
			By("creating the S3 credentials Secret")
			cmd := exec.Command("kubectl", "create", "secret", "generic", s3StreamingCredentials, "-n", namespace,
				"--from-literal=AWS_ACCESS_KEY_ID="+siloAccessKey,
				"--from-literal=AWS_SECRET_ACCESS_KEY="+siloSecretKey)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
		})

		AfterAll(func() {
			By("deleting the e2e-s3-streaming Instance, its PVC and Secrets")
			cmd := exec.Command("kubectl", "delete", "instance", s3StreamingInstanceName, "-n", namespace,
				"--ignore-not-found", "--timeout=3m")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "pvc", s3StreamingInstanceName+"-0-data", "-n", namespace,
				"--ignore-not-found")
			_, _ = utils.Run(cmd)
			cmd = exec.Command("kubectl", "delete", "secret", s3StreamingInstanceName+"-user-sysdba", userSecret,
				s3StreamingCredentials, "-n", namespace, "--ignore-not-found")
			_, _ = utils.Run(cmd)
		})

		It("should stream a scheduled backup into the bucket, without a backup PVC", func() {
			By("applying the Instance CR")
			applyS3Manifest(manifest)
			waitForS3InstanceNamed(s3StreamingInstanceName)

			By("never creating a backup PVC")
			cmd := exec.Command("kubectl", "get", "pvc", s3StreamingInstanceName+"-backup", "-n", namespace,
				"-o", "name", "--ignore-not-found")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(BeEmpty())

			By("finding nothing to restore from the empty bucket, then marking the primary volume restored")
			Expect(s3StreamingRestoreLogs()).To(ContainSubstring("holds no backup to restore"))
			Eventually(func() bool { return s3StreamingFileExists(s3RestoredMarker) }, time.Minute, 2*time.Second).
				Should(BeTrue())

			By("creating a marker table as the regular user, the database's owner")
			password, err := getSecretField(userSecret, "password")
			Expect(err).NotTo(HaveOccurred())
			_, err = s3LoginTo(s3StreamingInstanceName, s3UserKey, password,
				"CREATE TABLE MARKER (ID INTEGER);\nCOMMIT;\nINSERT INTO MARKER VALUES (42);\nCOMMIT;")
			Expect(err).NotTo(HaveOccurred())

			By("planting an hourly backup of the database older than the 2h retention")
			Expect(s3PlantFor(s3StreamingInstanceName, "hour/s3-20000101T000000Z.fbk")).To(Succeed())

			By("running the hourly CronJob's streaming backup")
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "cronjob", s3StreamingCronJob, "-n", namespace,
					"-o", "jsonpath={.spec.jobTemplate.spec.template.spec.initContainers[*].name}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("aws-install"))
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
			const manualJob = s3StreamingCronJob + "-manual"
			cmd = exec.Command("kubectl", "create", "job", manualJob, "--from=cronjob/"+s3StreamingCronJob, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			defer func() {
				cmd := exec.Command("kubectl", "delete", "job", manualJob, "-n", namespace, "--ignore-not-found")
				_, _ = utils.Run(cmd)
			}()
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "job", manualJob, "-n", namespace, "-o", "jsonpath={.status.succeeded}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("1"))
			}, 5*time.Minute, 2*time.Second).Should(Succeed())

			By("pruning the expired backup, keeping only new gbak backups, with the Firebird version recorded")
			// More than one when the CronJob's own hourly tick ran meanwhile;
			// waiting for it also keeps its in-flight .partial out.
			Eventually(func(g Gomega) {
				expectNoActiveJobs(g, s3StreamingCronJob)
				objects, err := s3ObjectsFor(s3StreamingInstanceName, hourlyFrequency)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(objects).NotTo(BeEmpty())
				for _, object := range objects {
					g.Expect(object.Key).To(MatchRegexp(`^hour/s3-[0-9]{8}T[0-9]{6}Z\.fbk$`))
					g.Expect(object.Key).NotTo(Equal("hour/s3-20000101T000000Z.fbk"))
					g.Expect(object.Size).To(BeNumerically(">", 500))
					g.Expect(object.Version).To(Equal(firebirdVersion))
				}
			}, 3*time.Minute, 5*time.Second).Should(Succeed())
		})

		It("should give the streaming container the AWS CLI with its own CA bundle, for https:// endpoints", func() {
			// Silo is plain http://, so the scheduled backup above never
			// verifies a certificate: check instead that the Firebird
			// image's container, which ships no CA certificates, runs the
			// AWS CLI aws-install copied in, CA bundle included.
			const caJob = s3StreamingCronJob + "-ca"
			cmd := exec.Command("kubectl", "create", "job", caJob, "--from=cronjob/"+s3StreamingCronJob,
				"-n", namespace, "--dry-run=client", "-o", "json")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			var job batchv1.Job
			Expect(json.Unmarshal([]byte(output), &job)).To(Succeed())
			job.OwnerReferences = nil
			job.Spec.Template.Spec.Containers[0].Command = []string{"sh", "-c",
				`/kubebird/aws/aws --version && grep -c "BEGIN CERTIFICATE" /kubebird/aws/awscli/botocore/cacert.pem`}
			manifest, err := json.Marshal(job)
			Expect(err).NotTo(HaveOccurred())
			cmd = exec.Command("kubectl", "create", "-f", "-")
			cmd.Stdin = strings.NewReader(string(manifest))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			defer func() {
				cmd := exec.Command("kubectl", "delete", "job", caJob, "-n", namespace, "--ignore-not-found")
				_, _ = utils.Run(cmd)
			}()
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "job", caJob, "-n", namespace,
					"-o", "jsonpath={.status.succeeded}/{.status.failed}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).NotTo(HavePrefix("/1"), "the CA bundle check failed")
				g.Expect(output).To(HavePrefix("1/"))
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
			cmd = exec.Command("kubectl", "logs", "job/"+caJob, "-n", namespace)
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("aws-cli/"))
		})

		It("should stream the delete-time backup", func() {
			By("deleting the Instance")
			cmd := exec.Command("kubectl", "delete", "instance", s3StreamingInstanceName, "-n", namespace, "--timeout=5m")
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("finding the database's and the security database's base backups, and no partial upload")
			objects, err := s3ObjectsFor(s3StreamingInstanceName, "base")
			Expect(err).NotTo(HaveOccurred())
			Expect(s3Keys(objects)).To(ConsistOf(
				"base/"+strings.TrimSuffix(s3DatabaseName, ".fdb")+".fbk",
				"base/"+securityDatabaseFile(".fbk"),
			))
			for _, o := range objects {
				Expect(o.Version).To(Equal(firebirdVersion), "%s's Firebird version", o.Key)
			}
		})

		It("should restore a database added after the first restore, restarting the pod once", func() {
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pvc", s3StreamingInstanceName+"-0-data", "-n", namespace,
					"-o", "name", "--ignore-not-found")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(BeEmpty())
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("re-applying the Instance CR with another database instead")
			applyS3Manifest(streamingManifest(lateDatabase))
			waitForS3InstanceDatabases(s3StreamingInstanceName, s3StreamingOtherDatabase)
			Expect(s3StreamingRestoreLogs()).To(ContainSubstring("Restoring the backups from S3"))
			cmd := exec.Command("kubectl", "get", "instance", s3StreamingInstanceName, "-n", namespace,
				"-o", "jsonpath={.status.warning}")
			output, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring(s3DatabaseName), "the backup of the database left out is orphaned")

			By("deleting the restored backups and marking the primary volume restored")
			Eventually(func(g Gomega) {
				g.Expect(s3StreamingFileExists(s3RestoredMarker)).To(BeTrue())
				g.Expect(s3StreamingFileExists("/var/lib/firebird/backup/base")).To(BeFalse())
			}, time.Minute, 2*time.Second).Should(Succeed())
			cmd = exec.Command("kubectl", "get", "pod", s3StreamingPodName, "-n", namespace, "-o", "jsonpath={.metadata.uid}")
			firstUID, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())

			By("adding the backed-up database back, which restarts the pod to restore it from the bucket")
			applyS3Manifest(streamingManifest(lateDatabase + s3Database))
			waitForS3InstanceDatabases(s3StreamingInstanceName, s3StreamingOtherDatabase+" "+s3DatabaseName)
			cmd = exec.Command("kubectl", "get", "pod", s3StreamingPodName, "-n", namespace, "-o", "jsonpath={.metadata.uid}")
			output, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Expect(output).NotTo(Equal(firstUID), "the pod was restarted")
			Expect(s3StreamingRestoreLogs()).To(ContainSubstring("Restoring the backups from S3"))

			By("finding the marker row as the regular user, with its retained Secret's password")
			password, err := getSecretField(userSecret, "password")
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				output, err := s3LoginTo(s3StreamingInstanceName, s3UserKey, password, "SELECT ID FROM MARKER;")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("42"))
			}, 2*time.Minute, 2*time.Second).Should(Succeed())

			By("deleting the restored backups and marking the primary volume restored again")
			Eventually(func(g Gomega) {
				g.Expect(s3StreamingFileExists(s3RestoredMarker)).To(BeTrue())
				g.Expect(s3StreamingFileExists("/var/lib/firebird/backup/base")).To(BeFalse())
			}, time.Minute, 2*time.Second).Should(Succeed())

			By("not restoring again when the pod restarts")
			cmd = exec.Command("kubectl", "delete", "pod", s3StreamingPodName, "-n", namespace, "--timeout=2m")
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred())
			Eventually(func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", s3StreamingPodName, "-n", namespace,
					"-o", "jsonpath={.status.containerStatuses[0].ready}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("true"))
			}, 3*time.Minute, 2*time.Second).Should(Succeed())
			Expect(s3StreamingRestoreLogs()).To(ContainSubstring("already restored"))
			output, err = s3LoginTo(s3StreamingInstanceName, s3UserKey, password, "SELECT ID FROM MARKER;")
			Expect(err).NotTo(HaveOccurred())
			Expect(output).To(ContainSubstring("42"))
		})
	})
}
