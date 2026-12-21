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

package controller

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

const (
	testS3Bucket      = "kubebird"
	testS3Credentials = "s3-credentials"
	testS3Endpoint    = "http://silo:9000"
	testS3Region      = "eu-west-1"
)

// s3TestInstance returns an Instance with a local backup volume and the
// given s3 destination (none when nil).
func s3TestInstance(s3 *kubebirdv1.S3BackupSpec) *kubebirdv1.Instance {
	destinations := []kubebirdv1.BackupDestinationSpec{
		{Local: &kubebirdv1.LocalBackupSpec{Storage: kubebirdv1.StorageVolumeSpec{Size: apiresource.MustParse("1Gi")}}},
	}
	if s3 != nil {
		destinations = append(destinations, kubebirdv1.BackupDestinationSpec{S3: s3})
	}
	return &kubebirdv1.Instance{
		ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: resourceNamespace},
		Spec: kubebirdv1.InstanceSpec{
			Image:     testImage,
			Version:   testVersion,
			Databases: []kubebirdv1.DatabaseSpec{{Name: "a.fdb"}},
			Backup: kubebirdv1.BackupSpec{
				Enabled:      true,
				Destinations: destinations,
				Retention:    kubebirdv1.RetentionSpec{Hour: "2h"},
			},
		},
		Status: kubebirdv1.InstanceStatus{Databases: []string{"a.fdb"}},
	}
}

func s3TestReconciler(t *testing.T, objs ...client.Object) *InstanceReconciler {
	t.Helper()
	scheme := newTestScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &InstanceReconciler{Client: c, Scheme: scheme}
}

func TestS3Destination(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	if got := s3Destination(s3TestInstance(s3)); got != s3 {
		t.Errorf("s3Destination() = %v, want the s3 entry", got)
	}
	if got := s3Destination(s3TestInstance(nil)); got != nil {
		t.Errorf("s3Destination() without an s3 entry = %v, want nil", got)
	}

	disabled := s3TestInstance(s3)
	disabled.Spec.Backup.Enabled = false
	if got := s3Destination(disabled); got != nil {
		t.Errorf("s3Destination() with backup disabled = %v, want nil", got)
	}

	noLocal := s3TestInstance(s3)
	noLocal.Spec.Backup.Destinations = noLocal.Spec.Backup.Destinations[1:]
	if got := s3Destination(noLocal); got != s3 {
		t.Errorf("s3Destination() without a local entry = %v, want the s3 entry", got)
	}
}

func TestS3Paths(t *testing.T) {
	cases := []struct {
		s3             kubebirdv1.S3BackupSpec
		url, uri, keys string
	}{
		{kubebirdv1.S3BackupSpec{Bucket: "b"}, "", "s3://b/default/test/hour", "default/test/hour/"},
		{kubebirdv1.S3BackupSpec{Bucket: "b", Endpoint: testS3Endpoint + "/", Prefix: "/x/y/"}, testS3Endpoint, "s3://b/x/y/hour", "x/y/hour/"},
		{kubebirdv1.S3BackupSpec{Bucket: "b", Endpoint: "minio.example.com:9000"}, "https://minio.example.com:9000", "s3://b/default/test/hour", "default/test/hour/"},
	}
	for _, c := range cases {
		instance := s3TestInstance(&c.s3)
		if got := s3EndpointURL(&c.s3); got != c.url {
			t.Errorf("s3EndpointURL(%+v) = %q, want %q", c.s3, got, c.url)
		}
		if got := s3URI(instance, &c.s3, backupFrequencyHour); got != c.uri {
			t.Errorf("s3URI(%+v) = %q, want %q", c.s3, got, c.uri)
		}
		if got := s3KeyPrefix(instance, &c.s3, backupFrequencyHour); got != c.keys {
			t.Errorf("s3KeyPrefix(%+v) = %q, want %q", c.s3, got, c.keys)
		}
	}
}

func TestS3SetupScript(t *testing.T) {
	pathStyle := s3SetupScript(binAWS, &kubebirdv1.S3BackupSpec{Bucket: "b", ForcePathStyle: true})
	for _, want := range []string{
		`printf '%s\n' '[default]' 's3 =' '  addressing_style = path' '  multipart_chunksize = 128MB' '  max_concurrent_requests = 2' > "$AWS_CONFIG_FILE"`,
		`if ! aws s3api head-bucket --bucket "b" >/dev/null 2>&1; then`,
		`aws s3 mb "s3://b"`,
	} {
		if !strings.Contains(pathStyle, want) {
			t.Errorf("setup script missing %q:\n%s", want, pathStyle)
		}
	}
	if auto := s3SetupScript(binAWS, &kubebirdv1.S3BackupSpec{Bucket: "b"}); strings.Contains(auto, "addressing_style") {
		t.Errorf("setup script without forcePathStyle sets the addressing style:\n%s", auto)
	}
	if got := awsCommand(binAWS, &kubebirdv1.S3BackupSpec{InsecureSkipTLSVerify: true}); got != "aws --no-verify-ssl" {
		t.Errorf("awsCommand() with insecureSkipTLSVerify = %q", got)
	}
}

func TestBackupFirebirdVersion(t *testing.T) {
	cases := []struct {
		name, spec, detected, version, want string
	}{
		{"spec.version, not detected yet", testFirebird4Version, "", testFirebird4Version, testFirebird4Version},
		{"spec.version, detected", testLatestVersion, testFirebird5Version, testLatestVersion, testFirebird5Version},
		{"a major upgrade's backup of the version upgraded from", testFirebird4Version, testVersion, testVersion, testVersion},
		{"the version upgraded from, as an image tag", testFirebird5Version, testFirebird4Version, "4", "4"},
	}
	for _, c := range cases {
		instance := s3TestInstance(nil)
		instance.Spec.Version = c.spec
		instance.Status.FirebirdVersion = c.detected
		if got := backupFirebirdVersion(instance, c.version); got != c.want {
			t.Errorf("%s: backupFirebirdVersion() = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestAWSEnv(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	env := awsEnv(s3)
	if envValue(env, "AWS_CONFIG_FILE") != awsConfigFile || envValue(env, "AWS_DEFAULT_REGION") != awsDefaultRegion {
		t.Errorf("awsEnv() = %v, want the config file and the default region", env)
	}
	for _, e := range env {
		if e.Name == "AWS_ENDPOINT_URL" || e.ValueFrom != nil {
			t.Errorf("awsEnv() for AWS S3 with ambient credentials sets %s", e.Name)
		}
	}

	s3.Region = testS3Region
	s3.Endpoint = testS3Endpoint
	s3.Credentials.SecretRef = testS3Credentials
	env = awsEnv(s3)
	if envValue(env, "AWS_DEFAULT_REGION") != testS3Region || envValue(env, "AWS_ENDPOINT_URL") != testS3Endpoint {
		t.Errorf("awsEnv() = %v, want the region and endpoint", env)
	}
	keys := map[string]bool{}
	for _, e := range env {
		if e.ValueFrom == nil {
			continue
		}
		ref := e.ValueFrom.SecretKeyRef
		if ref.Name != testS3Credentials || ref.Key != e.Name || *ref.Optional {
			t.Errorf("env %s = %+v, want key %s of %s, not optional", e.Name, ref, e.Name, testS3Credentials)
		}
		keys[e.Name] = true
	}
	if !keys[s3AccessKeyIDKey] || !keys[s3SecretAccessKeyKey] {
		t.Errorf("awsEnv() = %v, want both AWS keys", env)
	}
}

// TestMutateStatefulSetS3 checks the backup-restore initContainer runs
// before security-database-init, with the backup volume writable, and
// that nothing changes without an s3 destination.
func TestMutateStatefulSetS3(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	instance := s3TestInstance(s3)
	sysdba := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: sysdbaSecretRefName(instance), Namespace: instance.Namespace},
		Data:       map[string][]byte{sysdbaSecretPasswordKey: []byte("secret")},
	}
	r := s3TestReconciler(t, sysdba)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
	if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
		t.Fatal(err)
	}
	inits := sts.Spec.Template.Spec.InitContainers
	if len(inits) != 2 || inits[0].Name != backupRestoreInitContainerName || inits[1].Name != securityDatabaseInitContainerName {
		t.Fatalf("initContainers = %v, want backup-restore then security-database-init", containerNames(inits))
	}
	restore := inits[0]
	if restore.Image != defaultAWSCLIImage {
		t.Errorf("backup-restore image = %q, want %q", restore.Image, defaultAWSCLIImage)
	}
	if !hasMount(restore, backupVolumeName, backupDataMountPath, false) {
		t.Errorf("backup-restore mounts = %+v", restore.VolumeMounts)
	}
	if !strings.Contains(restore.Command[2], `aws s3 sync --only-show-errors --exclude "*.partial" "s3://kubebird/default/test/base"`) {
		t.Errorf("backup-restore script doesn't restore the base objects:\n%s", restore.Command[2])
	}
	if hasMount(restore, primaryVolumeName, primaryDataMountPath, true) {
		t.Error("backup-restore mounts the primary volume next to a local destination")
	}

	plain := s3TestInstance(nil)
	sts = &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: plain.Name, Namespace: plain.Namespace}}
	if err := r.mutateStatefulSet(context.Background(), sts, plain); err != nil {
		t.Fatal(err)
	}
	if n := containerNames(sts.Spec.Template.Spec.InitContainers); len(n) != 1 {
		t.Errorf("initContainers without s3 = %v, want only security-database-init", n)
	}
}

// TestMutateScheduledBackupCronJobS3 checks a frequency's Job runs the
// backup as an initContainer and the upload after it, with the same pod
// affinity and the backup volume mounted read-only.
func TestMutateScheduledBackupCronJobS3(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := s3TestInstance(s3)
	r := s3TestReconciler(t)
	hour := backupFrequencies[0]

	cronJob := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateScheduledBackupCronJob(cronJob, instance, hour); err != nil {
		t.Fatal(err)
	}
	pod := cronJob.Spec.JobTemplate.Spec.Template.Spec
	if n := containerNames(pod.InitContainers); len(n) != 1 || n[0] != containerName {
		t.Fatalf("initContainers = %v, want the firebird backup", n)
	}
	if !strings.Contains(pod.InitContainers[0].Command[2], "-action_backup") {
		t.Errorf("backup initContainer doesn't take the backup:\n%s", pod.InitContainers[0].Command[2])
	}
	if n := containerNames(pod.Containers); len(n) != 1 || n[0] != uploadContainerName {
		t.Fatalf("containers = %v, want upload", n)
	}
	upload := pod.Containers[0]
	if !hasMount(upload, backupVolumeName, backupDataMountPath, true) {
		t.Errorf("upload mounts = %+v, want the backup volume read-only", upload.VolumeMounts)
	}
	if upload.Image != defaultAWSCLIImage {
		t.Errorf("upload image = %q, want %q", upload.Image, defaultAWSCLIImage)
	}
	script := upload.Command[2]
	for _, want := range []string{
		`aws s3 sync --only-show-errors --exclude ".claim-*" "$@" --metadata "Firebird-Version=3.0.14" "/var/lib/firebird/backup/hour" "s3://kubebird/default/test/hour"`,
		`LIST=$(aws s3api list-objects-v2 --bucket "kubebird" --prefix "default/test/hour/" --query 'Contents[].Key' --output text)`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("upload script missing %q:\n%s", want, script)
		}
	}
	if pod.Affinity == nil || pod.Affinity.PodAffinity == nil {
		t.Error("the Job lost its pod affinity to the Firebird pod")
	}

	plain := s3TestInstance(nil)
	cronJob = &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Namespace: plain.Namespace}}
	if err := r.mutateScheduledBackupCronJob(cronJob, plain, hour); err != nil {
		t.Fatal(err)
	}
	pod = cronJob.Spec.JobTemplate.Spec.Template.Spec
	if len(pod.InitContainers) != 0 || len(pod.Containers) != 1 || pod.Containers[0].Name != containerName {
		t.Errorf("without s3, Job containers = %v/%v, want just firebird", containerNames(pod.InitContainers), containerNames(pod.Containers))
	}
}

// TestCreateDatabaseBackupPodS3 checks the delete-time backup Pod runs gbak
// as an initContainer, then the upload, which fails the Pod when it fails,
// its Secrets not optional.
func TestCreateDatabaseBackupPodS3(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := s3TestInstance(s3)
	r := s3TestReconciler(t, instance)

	if err := r.createDatabaseBackupPod(context.Background(), instance, testVersion); err == nil {
		t.Fatal("createDatabaseBackupPod() = nil, want a waiting error")
	}
	pod := &corev1.Pod{}
	if err := r.Get(context.Background(), types.NamespacedName{Name: databaseBackupPodName(instance), Namespace: instance.Namespace}, pod); err != nil {
		t.Fatal(err)
	}
	if n := containerNames(pod.Spec.InitContainers); len(n) != 1 || n[0] != containerName {
		t.Fatalf("initContainers = %v, want the gbak backup", n)
	}
	if n := containerNames(pod.Spec.Containers); len(n) != 1 || n[0] != uploadContainerName {
		t.Fatalf("containers = %v, want upload", n)
	}
	upload := pod.Spec.Containers[0]
	if strings.Contains(upload.Command[2], "exit 0") || strings.Contains(upload.Command[2], "timeout") ||
		!strings.Contains(upload.Command[2], `aws s3 sync --only-show-errors --metadata "Firebird-Version=3.0.14" "/var/lib/firebird/backup/base" "s3://kubebird/default/test/base"`) {
		t.Errorf("upload script isn't a failing upload of base:\n%s", upload.Command[2])
	}
	for _, e := range upload.Env {
		if e.ValueFrom != nil && *e.ValueFrom.SecretKeyRef.Optional {
			t.Errorf("env %s is optional", e.Name)
		}
	}
}

// TestPodFailureReasonInitContainer checks a failed gbak initContainer is
// reported, not just a failed container.
func TestPodFailureReasonInitContainer(t *testing.T) {
	pod := &corev1.Pod{Status: corev1.PodStatus{
		InitContainerStatuses: []corev1.ContainerStatus{{
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Message: "gbak failed"}},
		}},
	}}
	if got := podFailureReason(pod); got != "gbak failed" {
		t.Errorf("podFailureReason() = %q, want the initContainer's message", got)
	}
}

func TestReconcileS3Secrets(t *testing.T) {
	ctx := context.Background()

	t.Run("requires the credentials Secret to exist", func(t *testing.T) {
		instance := s3TestInstance(&kubebirdv1.S3BackupSpec{
			Bucket:      testS3Bucket,
			Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials},
		})
		r := s3TestReconciler(t)
		if err := r.reconcileS3Secrets(ctx, instance); err == nil || !strings.Contains(err.Error(), testS3Credentials) {
			t.Errorf("reconcileS3Secrets() = %v, want the missing credentials Secret reported", err)
		}

		credentials := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: testS3Credentials, Namespace: instance.Namespace}}
		r = s3TestReconciler(t, credentials)
		if err := r.reconcileS3Secrets(ctx, instance); err != nil {
			t.Errorf("reconcileS3Secrets() = %v, want nil", err)
		}
		if got := s3SecretNames(instance); len(got) != 1 || got[0] != testS3Credentials {
			t.Errorf("s3SecretNames() = %v", got)
		}
	})

	t.Run("creates no Secret with ambient credentials", func(t *testing.T) {
		instance := s3TestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
		r := s3TestReconciler(t)
		if err := r.reconcileS3Secrets(ctx, instance); err != nil {
			t.Fatal(err)
		}
		secrets := &corev1.SecretList{}
		if err := r.List(ctx, secrets); err != nil {
			t.Fatal(err)
		}
		if len(secrets.Items) != 0 {
			t.Errorf("reconcileS3Secrets() created %d Secrets, want none", len(secrets.Items))
		}
		if got := s3SecretNames(instance); got != nil {
			t.Errorf("s3SecretNames() = %v, want none", got)
		}
	})

	t.Run("does nothing without an s3 destination", func(t *testing.T) {
		r := s3TestReconciler(t)
		if err := r.reconcileS3Secrets(ctx, s3TestInstance(nil)); err != nil {
			t.Fatal(err)
		}
		if got := s3SecretNames(s3TestInstance(nil)); got != nil {
			t.Errorf("s3SecretNames() = %v, want none", got)
		}
	})
}

func containerNames(containers []corev1.Container) []string {
	names := make([]string, len(containers))
	for i, c := range containers {
		names[i] = c.Name
	}
	return names
}

func hasMount(c corev1.Container, volume, mountPath string, readOnly bool) bool {
	for _, m := range c.VolumeMounts {
		if m.Name == volume && m.MountPath == mountPath && m.ReadOnly == readOnly {
			return true
		}
	}
	return false
}
