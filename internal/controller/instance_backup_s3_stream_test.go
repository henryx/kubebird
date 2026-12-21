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
	"errors"
	"os"
	"os/exec"
	"path"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Versions the S3 tests tag backups with.
const (
	testFirebird4Version = "4.0.3"
	testLatestVersion    = "latest"
)

// s3RestoredAnnotationValue is what finishS3Restore sets
// s3RestoredAnnotationKey to.
const s3RestoredAnnotationValue = "true"

// The databases of s3StreamingTestInstance.
const (
	streamingTestDatabaseA = "a.fdb"
	streamingTestDatabaseB = "b.fdb"
)

// s3StreamingTestInstance returns an Instance with the given s3 destination
// and no local one, with streamingTestDatabaseA and streamingTestDatabaseB
// in status.databases.
func s3StreamingTestInstance(s3 *kubebirdv1.S3BackupSpec) *kubebirdv1.Instance {
	instance := s3TestInstance(s3)
	instance.Spec.Backup.Destinations = instance.Spec.Backup.Destinations[1:]
	instance.Spec.Databases = []kubebirdv1.DatabaseSpec{{Name: streamingTestDatabaseA}, {Name: streamingTestDatabaseB}}
	instance.Status.Databases = []string{streamingTestDatabaseA, streamingTestDatabaseB}
	return instance
}

func TestS3Streaming(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	disabled := s3StreamingTestInstance(s3)
	disabled.Spec.Backup.Enabled = false
	cases := []struct {
		name                 string
		instance             *kubebirdv1.Instance
		streaming, hasBackup bool
	}{
		{"local only", s3TestInstance(nil), false, true},
		{"local and s3", s3TestInstance(s3), false, true},
		{"s3 only", s3StreamingTestInstance(s3), true, true},
		{"s3 only, disabled", disabled, false, false},
		{"no destination", &kubebirdv1.Instance{Spec: kubebirdv1.InstanceSpec{Backup: kubebirdv1.BackupSpec{Enabled: true}}}, false, false},
	}

	for _, c := range cases {
		if got := s3Streaming(c.instance); got != c.streaming {
			t.Errorf("%s: s3Streaming() = %v, want %v", c.name, got, c.streaming)
		}
		if got := hasBackupDestination(c.instance); got != c.hasBackup {
			t.Errorf("%s: hasBackupDestination() = %v, want %v", c.name, got, c.hasBackup)
		}
	}
}

// TestMutateStatefulSetS3Streaming checks the StatefulSet restores into an
// emptyDir backup volume, never the backup PVC, with backup-restore able
// to see the primary volume's s3RestoredMarker, and that
// security-database-init restores from it.
func TestMutateStatefulSetS3Streaming(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket}
	instance := s3StreamingTestInstance(s3)
	sysdba := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: sysdbaSecretRefName(instance), Namespace: instance.Namespace},
		Data:       map[string][]byte{sysdbaSecretPasswordKey: []byte("secret")},
	}
	r := s3TestReconciler(t, sysdba)

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
	if err := r.mutateStatefulSet(context.Background(), sts, instance); err != nil {
		t.Fatal(err)
	}
	spec := sts.Spec.Template.Spec
	var backup *corev1.Volume
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == backupVolumeName {
			backup = &spec.Volumes[i]
		}
	}
	if backup == nil || backup.EmptyDir == nil || backup.PersistentVolumeClaim != nil {
		t.Fatalf("backup volume = %+v, want an emptyDir", backup)
	}
	inits := spec.InitContainers
	if len(inits) != 2 || inits[0].Name != backupRestoreInitContainerName || inits[1].Name != securityDatabaseInitContainerName {
		t.Fatalf("initContainers = %v, want backup-restore then security-database-init", containerNames(inits))
	}
	restore := inits[0]
	if !hasMount(restore, backupVolumeName, backupDataMountPath, false) || !hasMount(restore, primaryVolumeName, primaryDataMountPath, true) {
		t.Errorf("backup-restore mounts = %+v, want the backup volume and the primary one read-only", restore.VolumeMounts)
	}
	if !strings.Contains(restore.Command[2], s3RestoredMarker) {
		t.Errorf("backup-restore script doesn't check %s:\n%s", s3RestoredMarker, restore.Command[2])
	}
	if !hasMount(inits[1], backupVolumeName, backupDataMountPath, false) || !strings.Contains(inits[1].Command[2], "security*.fbk") {
		t.Errorf("security-database-init doesn't restore from the backup volume: %+v\n%s", inits[1].VolumeMounts, inits[1].Command[2])
	}
	if !hasMount(spec.Containers[0], backupVolumeName, backupDataMountPath, false) {
		t.Errorf("firebird mounts = %+v, want the backup volume", spec.Containers[0].VolumeMounts)
	}
}

// TestMutateScheduledBackupCronJobS3Streaming checks a frequency's Job
// streams from the Firebird image with the AWS CLI copied in, mounting no
// backup PVC and free to run on any node.
func TestMutateScheduledBackupCronJobS3Streaming(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := s3StreamingTestInstance(s3)
	r := s3TestReconciler(t)

	cronJob := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Namespace: instance.Namespace}}
	if err := r.mutateScheduledBackupCronJob(cronJob, instance, backupFrequencies[0]); err != nil {
		t.Fatal(err)
	}
	pod := cronJob.Spec.JobTemplate.Spec.Template.Spec
	if pod.Affinity != nil {
		t.Errorf("affinity = %+v, want none", pod.Affinity)
	}
	checkStreamingPod(t, pod, false)
	backup := pod.Containers[0]
	if backup.Image != backupImage(instance) {
		t.Errorf("backup image = %q, want %q", backup.Image, backupImage(instance))
	}
	if !strings.Contains(backup.Command[2], `s3_stream "s3://kubebird/default/test/hour/a-""$TS".fbk gbak -backup -se test/3050:service_mgr "/var/lib/firebird/data/a.fdb" stdout`) {
		t.Errorf("backup script doesn't stream a.fdb:\n%s", backup.Command[2])
	}
	envs := map[string]bool{}
	for _, e := range backup.Env {
		envs[e.Name] = true
	}
	for _, name := range []string{"SYSDBA_PASSWORD", "AWS_CONFIG_FILE", s3AccessKeyIDKey, s3SecretAccessKeyKey} {
		if !envs[name] {
			t.Errorf("backup env misses %s", name)
		}
	}
}

// TestCreateDatabaseBackupPodS3Streaming checks the delete-time backup Pod
// streams from the Firebird image with the AWS CLI copied in, mounting no
// backup PVC, its Secrets required.
func TestCreateDatabaseBackupPodS3Streaming(t *testing.T) {
	s3 := &kubebirdv1.S3BackupSpec{Bucket: testS3Bucket, Credentials: kubebirdv1.S3CredentialsSpec{SecretRef: testS3Credentials}}
	instance := s3StreamingTestInstance(s3)
	r := s3TestReconciler(t, instance)

	if err := r.createDatabaseBackupPod(context.Background(), instance, "3.0.14"); err == nil {
		t.Fatal("createDatabaseBackupPod() = nil, want a waiting error")
	}
	pod := &corev1.Pod{}
	if err := r.Get(context.Background(), types.NamespacedName{Name: databaseBackupPodName(instance), Namespace: instance.Namespace}, pod); err != nil {
		t.Fatal(err)
	}
	checkStreamingPod(t, pod.Spec, true)
	backup := pod.Spec.Containers[0]
	if !strings.Contains(backup.Command[2], `s3_stream "s3://kubebird/default/test/base/security3.fbk" gbak -backup "/var/lib/firebird/data/security3.fdb" stdout`) {
		t.Errorf("backup script doesn't stream the security database:\n%s", backup.Command[2])
	}
	if strings.Contains(backup.Command[2], "exit 0") {
		t.Errorf("backup script is best effort:\n%s", backup.Command[2])
	}
	for _, e := range backup.Env {
		if e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil && *e.ValueFrom.SecretKeyRef.Optional {
			t.Errorf("env %s is optional", e.Name)
		}
	}
}

// checkStreamingPod checks pod runs a single firebird container streaming
// with the AWS CLI copied in by the aws-install initContainer, without the backup
// volume. primary is whether it mounts the primary volume.
func checkStreamingPod(t *testing.T, pod corev1.PodSpec, primary bool) {
	t.Helper()
	if n := containerNames(pod.InitContainers); len(n) != 1 || n[0] != awsInstallContainerName {
		t.Fatalf("initContainers = %v, want aws-install", n)
	}
	if n := containerNames(pod.Containers); len(n) != 1 || n[0] != containerName {
		t.Fatalf("containers = %v, want firebird", n)
	}
	install, backup := pod.InitContainers[0], pod.Containers[0]
	if install.Image != defaultAWSCLIImage || !strings.Contains(install.Command[2], streamingAWSDir) ||
		!hasMount(install, streamingAWSVolumeName, streamingAWSDir, false) {
		t.Errorf("aws-install = %+v", install)
	}
	if !hasMount(backup, streamingAWSVolumeName, streamingAWSDir, true) {
		t.Errorf("backup mounts = %+v, want the AWS CLI", backup.VolumeMounts)
	}
	if !strings.Contains(backup.Command[2], streamingAWSBin+" s3 cp") {
		t.Errorf("backup script doesn't stream with the copied AWS CLI:\n%s", backup.Command[2])
	}
	if hasMount(backup, primaryVolumeName, primaryDataMountPath, false) != primary {
		t.Errorf("backup mounts = %+v, want the primary volume: %v", backup.VolumeMounts, primary)
	}
	for _, v := range pod.Volumes {
		if v.Name == backupVolumeName || (v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == "test-backup") {
			t.Errorf("volume %s: the backup volume is mounted", v.Name)
		}
	}
}

// envValue returns the plain value of env's variable name, or "".
func envValue(env []corev1.EnvVar, name string) string {
	for _, e := range env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// TestAWSInstallScript runs aws-install's command under sh, its paths
// moved into a temp dir and, on PATH, an "aws" symlink to a stand-in
// distribution (as in the image, where it resolves into
// /usr/local/aws-cli/v2/<version>/dist): it copies the whole distribution
// the symlink resolves to, CA bundle included.
func TestAWSInstallScript(t *testing.T) {
	dir := t.TempDir()
	dist := path.Join(dir, "dist")
	for _, d := range []string{"path", "bin", path.Join("dist", "awscli", "botocore")} {
		if err := os.MkdirAll(path.Join(dir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeTestFile(t, path.Join(dist, binAWS), "#!/bin/sh\n")
	if err := os.Chmod(path.Join(dist, binAWS), 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, path.Join(dist, "awscli", "botocore", "cacert.pem"), "certs")
	if err := os.Symlink(path.Join(dist, binAWS), path.Join(dir, "path", binAWS)); err != nil {
		t.Fatal(err)
	}
	script := strings.ReplaceAll(awsInstallScript(), streamingAWSDir, path.Join(dir, "bin"))
	cmd := exec.Command("sh", "-ec", script)
	cmd.Env = append(os.Environ(), "PATH="+path.Join(dir, "path")+":/usr/bin:/bin")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	if info, err := os.Lstat(path.Join(dir, "bin", binAWS)); err != nil || !info.Mode().IsRegular() {
		t.Errorf("aws not copied as a file: %v, %v", info, err)
	}
	if got, err := os.ReadFile(path.Join(dir, "bin", "awscli", "botocore", "cacert.pem")); string(got) != "certs" {
		t.Errorf("CA bundle = %q, %v, want it copied with the distribution", got, err)
	}
}

// s3RestoreTestPod returns instance's Firebird pod, ready unless told
// otherwise, with the given annotations.
func s3RestoreTestPod(instance *kubebirdv1.Instance, ready bool, annotations map[string]string) *corev1.Pod {
	status := corev1.ConditionTrue
	if !ready {
		status = corev1.ConditionFalse
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: firebirdPodName(instance), Namespace: instance.Namespace, Annotations: annotations},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}},
	}
}

// TestReconcileS3RestoreWithoutExec covers the reconcileS3Restore paths
// that never exec into the pod (the reconciler has no ClientSet, so an
// exec attempt would panic): waiting for a missing or unready pod, and a
// pod already annotated as restored with nothing pending, the steady state
// of an Instance with or without databases.
func TestReconcileS3RestoreWithoutExec(t *testing.T) {
	instance := s3StreamingTestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
	restored := map[string]string{s3RestoredAnnotationKey: s3RestoredAnnotationValue}
	cases := []struct {
		name    string
		pod     *corev1.Pod
		pending bool
		waiting bool
	}{
		{"no pod", nil, false, true},
		{"unready pod", s3RestoreTestPod(instance, false, nil), true, true},
		{"restored, nothing pending", s3RestoreTestPod(instance, true, restored), false, false},
	}
	for _, c := range cases {
		objs := []client.Object{instance}
		if c.pod != nil {
			objs = append(objs, c.pod)
		}
		cl := versionTestClient(t, objs...)
		r := &InstanceReconciler{Client: cl, Scheme: cl.Scheme()}
		err := r.reconcileS3Restore(context.Background(), instance, c.pending)
		if _, isWaiting := errors.AsType[*waitingError](err); isWaiting != c.waiting || (!c.waiting && err != nil) {
			t.Errorf("%s: reconcileS3Restore() = %v, want waiting %v", c.name, err, c.waiting)
		}
	}
}

// TestReconcileDatabasesS3StreamingSteadyState checks that an S3-only
// Instance with nothing to create or drop, whose pod is already annotated
// as restored, doesn't exec into the pod, whether or not it has databases.
func TestReconcileDatabasesS3StreamingSteadyState(t *testing.T) {
	for _, databases := range [][]kubebirdv1.DatabaseSpec{nil, {{Name: streamingTestDatabaseA}}} {
		instance := s3StreamingTestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
		instance.Spec.Databases = databases
		instance.Status.Databases = nil
		for _, db := range databases {
			instance.Status.Databases = append(instance.Status.Databases, db.Name)
		}
		pod := s3RestoreTestPod(instance, true, map[string]string{s3RestoredAnnotationKey: s3RestoredAnnotationValue})
		cl := versionTestClient(t, instance, pod)
		r := &InstanceReconciler{Client: cl, Scheme: cl.Scheme()}
		sts := &appsv1.StatefulSet{Status: appsv1.StatefulSetStatus{ReadyReplicas: 1}}
		if err := r.reconcileDatabases(context.Background(), instance, sts); err != nil {
			t.Errorf("with %d databases: reconcileDatabases() = %v", len(databases), err)
		}
	}
}

// TestReconcileS3Restore covers the reconcileS3Restore paths that exec into
// the pod: with nothing pending, a pod not yet annotated cleans up the
// restored backups and leaves the marker; with a database pending, a pod
// without the marker restored the base backups at its start, so restoring
// goes ahead, while one with the marker restored them before, so it's
// restarted to restore them again.
func TestReconcileS3Restore(t *testing.T) {
	ctx := context.Background()
	newEnv := func(t *testing.T) (*InstanceReconciler, *fakePod, *corev1.Pod) {
		t.Helper()
		instance := s3StreamingTestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
		firebird := s3RestoreTestPod(instance, true, nil)
		firebird.UID = "firebird-uid"
		pod := newFakePod(t)
		pod.write(t, backupPath(streamingTestDatabaseA), "restored from S3")
		return fakePodReconciler(t, pod, instance, firebird), pod, firebird
	}
	instanceOf := func(t *testing.T, r *InstanceReconciler) *kubebirdv1.Instance {
		t.Helper()
		instance := s3StreamingTestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
		reread(t, r, instance)
		return instance
	}
	getPod := func(r *InstanceReconciler, firebird *corev1.Pod) (*corev1.Pod, error) {
		got := &corev1.Pod{}
		return got, r.Get(ctx, client.ObjectKeyFromObject(firebird), got)
	}

	t.Run("nothing pending", func(t *testing.T) {
		r, pod, firebird := newEnv(t)
		if err := r.reconcileS3Restore(ctx, instanceOf(t, r), false); err != nil {
			t.Fatalf("reconcileS3Restore() = %v", err)
		}
		if pod.exists(instanceBackupDir()) || !pod.exists(s3RestoredMarker) {
			t.Errorf("backups left: %v, marker left: %v; want false, true", pod.exists(instanceBackupDir()),
				pod.exists(s3RestoredMarker))
		}
		got, err := getPod(r, firebird)
		if err != nil || got.Annotations[s3RestoredAnnotationKey] != s3RestoredAnnotationValue {
			t.Errorf("pod annotations = %v, %v; want it annotated as restored", got.Annotations, err)
		}
	})

	t.Run("pending, restored at the pod's start", func(t *testing.T) {
		r, pod, firebird := newEnv(t)
		if err := r.reconcileS3Restore(ctx, instanceOf(t, r), true); err != nil {
			t.Fatalf("reconcileS3Restore() = %v", err)
		}
		if _, err := getPod(r, firebird); err != nil {
			t.Errorf("pod: %v, want it left running", err)
		}
		if !pod.exists(backupPath(streamingTestDatabaseA)) {
			t.Error("the restored backups were removed before restoring from them")
		}
	})

	t.Run("pending, restored before", func(t *testing.T) {
		r, pod, firebird := newEnv(t)
		pod.write(t, s3RestoredMarker, "")
		err := r.reconcileS3Restore(ctx, instanceOf(t, r), true)
		if _, ok := errors.AsType[*waitingError](err); !ok {
			t.Fatalf("reconcileS3Restore() = %v, want waiting for the restart", err)
		}
		if pod.exists(s3RestoredMarker) {
			t.Error("the marker is still there, so the restarted pod won't restore")
		}
		if _, err := getPod(r, firebird); !apierrors.IsNotFound(err) {
			t.Errorf("pod: %v, want it deleted", err)
		}
	})
}

// TestReconcileDatabasesFinishesS3Restore checks that, without a local
// destination, creating a pending database ends with the backups restored
// from S3 cleaned up, the marker left and the pod annotated.
func TestReconcileDatabasesFinishesS3Restore(t *testing.T) {
	ctx := context.Background()
	instance := s3StreamingTestInstance(&kubebirdv1.S3BackupSpec{Bucket: testS3Bucket})
	instance.Status.Databases = []string{streamingTestDatabaseA}
	firebird := s3RestoreTestPod(instance, true, nil)
	pod := newFakePod(t)
	r := fakePodReconciler(t, pod, instance, firebird)

	if err := r.reconcileDatabases(ctx, instance, readyStatefulSet()); err != nil {
		t.Fatalf("reconcileDatabases() = %v", err)
	}
	if !pod.exists(dataPath(streamingTestDatabaseB)) || !pod.exists(s3RestoredMarker) {
		t.Errorf("%s created: %v, marker left: %v; want both", streamingTestDatabaseB,
			pod.exists(dataPath(streamingTestDatabaseB)), pod.exists(s3RestoredMarker))
	}
	got := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(firebird), got); err != nil ||
		got.Annotations[s3RestoredAnnotationKey] != s3RestoredAnnotationValue {
		t.Errorf("pod annotations = %v, %v; want it annotated as restored", got.Annotations, err)
	}
}
