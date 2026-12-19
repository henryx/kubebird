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
	"fmt"
	"path"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// An s3 destination without a local one streams every backup straight into
// the bucket, with no backup PVC at all: gbak writes the backup to its
// stdout, and "aws s3 cp -" uploads it as the object it would have been on
// the backup volume. gbak runs from the Firebird image, which has no AWS
// CLI, and the AWS CLI from its own, which has no gbak, while a pipe can't
// cross containers: so an initContainer copies the AWS CLI's whole
// self-contained (PyInstaller) distribution, about 280 MB, from its image
// into an emptyDir, and the Firebird image's container runs it from there
// (streamingAWSBin). Confirmed against the 3.0.14, 4.0.3 and 5.0.4 images
// that it runs there, and that it verifies an https:// endpoint's
// certificate (AWS S3's) with the CA bundle it ships itself
// (botocore/cacert.pem), although the Firebird images have no CA
// certificates of their own: unlike a Go binary, it needs none copied in.
//
// Confirmed against the 3.0.14, 4.0.3 and 5.0.4 images: "gbak -backup -se
// <host>/<port>:service_mgr <database> stdout" streams a valid backup from
// the live server, and so does a local "gbak -backup <file> stdout" with
// the server stopped, security database included. A wrong password, a
// missing database or the server dying mid-stream make gbak exit non-zero.
// "aws s3 cp -" can't see that, and uploads whatever it got with exit
// status 0 (confirmed against the AWS CLI 2.42.6), so every stream goes
// into an s3PartialSuffix object first, renamed only once gbak (and gzip)
// succeeded (see streamingFunctionsScript).
//
// Only gbak backups can be streamed this way (the CRD requires a local
// destination for mode.type physical), and the security database is still
// only backed up at deletion and by a major upgrade, as with a local
// destination.
const (
	// streamingAWSVolumeName and streamingAWSDir hold the AWS CLI's
	// distribution copied by the awsInstallContainerName initContainer.
	streamingAWSVolumeName = "aws-cli"
	streamingAWSDir        = "/kubebird/aws"

	// awsInstallContainerName names the initContainer copying the AWS
	// CLI's distribution into streamingAWSDir.
	awsInstallContainerName = "aws-install"

	// streamingGbakStdout is the backup file name gbak treats as its
	// standard output.
	streamingGbakStdout = "stdout"

	// streamingFailedFile flags a failed stage of a stream (see
	// streamingFunctionsScript), since a pipeline's exit status is only
	// its last command's.
	streamingFailedFile = "/tmp/.kubebird-stream-failed"
)

// streamingAWSBin is the AWS CLI the containers streaming backups run.
var streamingAWSBin = path.Join(streamingAWSDir, binAWS)

// awsInstallScript renders aws-install's command: copy the directory the
// image's aws command resolves to (its PyInstaller distribution, binary,
// libraries and CA bundle alike).
func awsInstallScript() string {
	return fmt.Sprintf("cp -a \"$(dirname \"$(readlink -f \"$(command -v %s)\")\")/.\" %q\n", binAWS, streamingAWSDir+"/")
}

// s3RestoredMarker is the file finishS3Restore leaves on the primary volume
// once every database has been restored (or created), so the
// backup-restore initContainer doesn't restore from the bucket again on
// every later start of the pod (see s3BootstrapScript). A major upgrade,
// deleting the Instance or losing the primary volume take it away along
// with the primary volume, so the next start restores again; so does
// adding a database (see reconcileS3Restore), which removes it.
var s3RestoredMarker = path.Join(primaryDataMountPath, ".kubebird-s3-restored")

// addS3RestoreToPodTemplate puts the backup-restore initContainer first in
// the Firebird pod, with an s3 destination: it restores the backup volume's
// base directory from S3 when it's due, before security-database-init
// looks for a security database backup in it (see s3BootstrapScript).
func addS3RestoreToPodTemplate(sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) {
	s3 := s3Destination(instance)
	if s3 == nil {
		return
	}
	restore := awsCLIContainer(s3, backupRestoreInitContainerName, s3BootstrapScript(instance, s3), true)
	if s3Streaming(instance) {
		// To find s3RestoredMarker.
		restore.VolumeMounts = append(restore.VolumeMounts,
			corev1.VolumeMount{Name: primaryVolumeName, MountPath: primaryDataMountPath, ReadOnly: true})
	}
	template := &sts.Spec.Template
	template.Spec.InitContainers = append([]corev1.Container{restore}, template.Spec.InitContainers...)
}

// s3Streaming reports whether the instance streams its backups into an s3
// destination, i.e. has one and no local destination to stage them in.
func s3Streaming(instance *kubebirdv1.Instance) bool {
	return s3Destination(instance) != nil && backupVolumeSpec(instance) == nil
}

// hasBackupDestination reports whether the instance backs up anywhere: a
// local destination (backupVolumeSpec), an s3 one (s3Destination), or
// both. Deletion, major upgrades, scheduled backups and restores all only
// need one.
func hasBackupDestination(instance *kubebirdv1.Instance) bool {
	return backupVolumeSpec(instance) != nil || s3Destination(instance) != nil
}

// backupVolume returns the StatefulSet's backup volume: the backup PVC with
// a local destination, otherwise an emptyDir the backup-restore
// initContainer restores "<prefix>/base" into (see s3BootstrapScript),
// from which security-database-init and restoreDatabaseIfBackedUp restore
// as from a local backup.
func backupVolume(instance *kubebirdv1.Instance) corev1.Volume {
	if backupVolumeSpec(instance) == nil {
		return corev1.Volume{Name: backupVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}
	}
	return corev1.Volume{
		Name: backupVolumeName,
		VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: backupPVCName(instance)},
		},
	}
}

// addStreamingAWS sets podSpec up for container, one of its containers
// running the Firebird image, to stream backups with streamingAWSBin: an
// initContainer copying the AWS CLI into the emptyDir both mount, plus the
// AWS CLI's environment.
func addStreamingAWS(podSpec *corev1.PodSpec, container *corev1.Container, s3 *kubebirdv1.S3BackupSpec) {
	podSpec.InitContainers = append(podSpec.InitContainers, corev1.Container{
		Name:  awsInstallContainerName,
		Image: awsCLIImage(s3),
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: ptr.To(false),
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Command:      []string{"sh", "-c", awsInstallScript()},
		VolumeMounts: []corev1.VolumeMount{{Name: streamingAWSVolumeName, MountPath: streamingAWSDir}},
	})
	podSpec.Volumes = append(podSpec.Volumes,
		corev1.Volume{Name: streamingAWSVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	)
	container.Env = append(container.Env, awsEnv(s3)...)
	container.VolumeMounts = append(container.VolumeMounts,
		corev1.VolumeMount{Name: streamingAWSVolumeName, MountPath: streamingAWSDir, ReadOnly: true},
	)
}

// streamingFunctionsScript renders the s3_stream shell function the
// streaming scripts call as "s3_stream <object URI> <command> [<arg>...]":
// it runs the command (gbak), gzip-compresses its output when compress is
// set, and uploads it into "<object>.partial" with "aws s3 cp -". Since
// dash has no pipefail, every stage touches streamingFailedFile when it
// fails. Only when none did is the object renamed to its final name (a
// server-side copy, which keeps its metadata); otherwise the partial
// object is deleted (best effort: a leftover expires like a backup, see
// s3PruneScript, and is never restored) and the function fails, which
// fails the script under set -e. Every object records version (see
// firebirdVersionMetadata). aws is the command line to run (see
// awsCommand).
func streamingFunctionsScript(aws, version string, compress bool) string {
	upload := fmt.Sprintf("%s s3 cp --only-show-errors %s - \"$OBJ%s\"", aws, s3Metadata(version), s3PartialSuffix)
	stream := fmt.Sprintf(`{ "$@" || touch "$FAILED"; } | %s || touch "$FAILED"`, upload)
	if compress {
		stream = fmt.Sprintf(`{ { "$@" || touch "$FAILED"; } | { gzip -c || touch "$FAILED"; }; } | %s || touch "$FAILED"`, upload)
	}
	return fmt.Sprintf(`FAILED=%[1]q
s3_stream() {
	OBJ=$1
	shift
	rm -f "$FAILED"
	%[2]s
	if [ -e "$FAILED" ]; then
		%[3]s s3 rm --only-show-errors "$OBJ%[4]s" >/dev/null 2>&1 || true
		echo "Failed to back up into $OBJ" >&2
		return 1
	fi
	%[3]s s3 mv --only-show-errors "$OBJ%[4]s" "$OBJ"
	echo "Backed up into $OBJ"
}
`, streamingFailedFile, stream, aws, s3PartialSuffix)
}

// s3ClaimTimestampScript renders the shell snippet that sets $TS to a UTC
// timestamp (scheduledBackupTimestampDate) no other streaming run of the
// same frequency uses, the counterpart of
// scheduledBackupUniqueTimestampScript without a shared filesystem: a run
// claims the current timestamp by putting the empty object
// "<dir>/.claim-$TS" with "If-None-Match: *", which the server only
// accepts when no such object exists yet, so of several runs starting
// within the same second only one gets it (confirmed against Silo: the
// others get PreconditionFailed; a server ignoring the header lets them
// share it, and the later run's backups replace the earlier one's). It
// also skips a timestamp an object right under dir already carries (a run
// that finished within the same second it started and has dropped its
// claim since, or one still uploading). Any other failure to claim fails
// the script. The claim is deleted when the script exits; one left behind
// by a killed run is pruned along with expired backups (see
// s3PruneScript).
func s3ClaimTimestampScript(aws string, instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, dir string) string {
	keyPrefix := s3KeyPrefix(instance, s3, dir)
	claim := fmt.Sprintf("%q\"$TS\"", s3URI(instance, s3, dir)+"/"+scheduledBackupClaimPrefix)
	return fmt.Sprintf(`while :; do
	TS=$(date -u %[1]s)
	if OUT=$(%[2]s s3api put-object --bucket %[3]q --key %[4]q"$TS" --if-none-match '*' 2>&1); then
		LIST=$(%[5]s)
		case "$LIST" in
		*"-$TS."*) %[2]s s3 rm --only-show-errors %[6]s ;;
		*) break ;;
		esac
	else
		case "$OUT" in
		*PreconditionFailed*) ;;
		*) echo "$OUT" >&2; exit 1 ;;
		esac
	fi
	sleep 1
done
trap '%[2]s s3 rm --only-show-errors %[6]s >/dev/null 2>&1 || true' EXIT
`, scheduledBackupTimestampDate, aws, s3.Bucket, keyPrefix+scheduledBackupClaimPrefix,
		s3ListScript(aws, s3, keyPrefix, true), claim)
}

// streamingScheduledBackupScript renders the script a frequency's Jobs run
// without a local destination, in place of scheduledBackupScript and
// s3UploadScript together: after claiming a unique timestamp (see
// s3ClaimTimestampScript), the live server's gbak backup of every database
// in status.databases (through the Services API, like
// scheduledBackupScript's, but to the client's stdout) is streamed into
// "<prefix>/<frequency>/<database>-$TS.fbk" (".fbk.gz" when
// spec.backup.compress is true), the same name it would have on a backup
// volume, from a replica when backupFromReplica (see backupSourceScript);
// then the frequency's objects older than its retention are pruned (see
// s3PruneScript). Under set -e, a failed backup fails the Job
// before pruning anything. Expects $SYSDBA_PASSWORD to be set.
func streamingScheduledBackupScript(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, freq backupFrequency) string {
	aws := awsCommand(streamingAWSBin, s3)
	conn := backupServiceConnection(instance)
	uri := s3URI(instance, s3, freq.name)
	suffix := ".fbk"
	if instance.Spec.Backup.Compress {
		suffix += ".gz"
	}
	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString(s3SetupScript(aws, s3))
	b.WriteString(streamingFunctionsScript(aws, backupFirebirdVersion(instance, instance.Spec.Version), instance.Spec.Backup.Compress))
	b.WriteString(s3ClaimTimestampScript(aws, instance, s3, freq.name))
	if backupFromReplica(instance) {
		b.WriteString(backupSourceScript(instance))
		conn = `"$CONN"`
	}
	for _, name := range instance.Status.Databases {
		obj := fmt.Sprintf("%q\"$TS\"%s", uri+"/"+strings.TrimSuffix(name, ".fdb")+"-", suffix)
		fmt.Fprintf(&b, "s3_stream %s %s -backup -se %s %q %s %s %s %s \"$SYSDBA_PASSWORD\"\n",
			obj, binGbak, conn, path.Join(primaryDataMountPath, name), streamingGbakStdout, flagUser, sysdbaUsername, flagPassword)
	}
	b.WriteString(s3PruneScript(aws, instance, s3, freq.name, frequencyRetention(instance, freq)))
	return b.String()
}

// streamingBaseBackupScript renders the script the delete-time (and major
// upgrade) backup Pod runs without a local destination, in place of
// databaseBackupScript and s3BaseUploadScript together: the same local
// gbak backups, of every database in status.databases and then the
// security database, with the server stopped, each streamed into the
// "<prefix>/base" object databaseBackupScript's file would have been
// synced to, replacing it. Not best effort, like s3BaseUploadScript: the
// primary volume is released right after, so these objects are the only
// copy left, and any failure fails the Pod, which backupDatabasesOffline
// then retries. version is as for databaseBackupScript.
func streamingBaseBackupScript(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, version string) string {
	aws := awsCommand(streamingAWSBin, s3)
	uri := s3URI(instance, s3, backupBaseDirName)
	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString(s3SetupScript(aws, s3))
	b.WriteString(streamingFunctionsScript(aws, backupFirebirdVersion(instance, version), false))
	for _, name := range instance.Status.Databases {
		fmt.Fprintf(&b, "s3_stream %q %s -backup %q %s\n",
			uri+"/"+backupFileName(name), binGbak, path.Join(primaryDataMountPath, name), streamingGbakStdout)
	}
	src := path.Join(primaryDataMountPath, securityDatabaseFileNameForVersion(version))
	b.WriteString(ifSecurityDatabaseExists(src, fmt.Sprintf("s3_stream %q %s -backup %q %s\n",
		uri+"/"+path.Base(securityDatabaseBackupPathForVersion(version)), binGbak, src, streamingGbakStdout)))
	b.WriteString("echo \"Uploaded the backup to S3\"\n")
	return b.String()
}

// s3RestoredAnnotationKey marks the Firebird pod once finishS3Restore has
// run for it, so a steady-state reconcile doesn't exec into the pod to
// leave s3RestoredMarker again. A pod recreated by the StatefulSet
// controller comes back without it, so finishS3Restore runs once per pod.
const s3RestoredAnnotationKey = "kubebird.github.io/s3-restored"

// reconcileS3Restore runs, only without a local destination, before
// reconcileDatabases creates or restores any database. The backup-restore
// initContainer only restores "<prefix>/base" into the emptyDir when the
// primary volume lacks s3RestoredMarker (see s3BootstrapScript).
//
// With no pending database, there's nothing left to restore (the security
// database was checked by security-database-init when the pod started), so
// it leaves the marker through finishS3Restore, once per pod: an Instance
// with no databases doesn't restore again on every start.
//
// With a pending database, it checks the marker: when it's missing, the
// pod's start restored the base backups and reconcileDatabases can
// restore from them. When it's there, a database was added after the
// first restore and the base backups are gone, while the Firebird
// container has no AWS CLI or S3 credentials to fetch them: so it removes the
// marker and deletes the pod, whose next start restores them again, then
// reports that it's waiting. That's a restart for every database added
// later, even one the bucket has no backup of.
func (r *InstanceReconciler) reconcileS3Restore(ctx context.Context, instance *kubebirdv1.Instance, pending bool) error {
	if !s3Streaming(instance) {
		return nil
	}
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: firebirdPodName(instance)}, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return waiting("Waiting for the Firebird pod to start")
		}
		return fmt.Errorf("failed to get Firebird pod: %w", err)
	}
	if pod.DeletionTimestamp != nil || !podReady(pod) {
		return waiting("Waiting for the Firebird pod to be ready")
	}

	if !pending {
		if pod.Annotations[s3RestoredAnnotationKey] != "" {
			return nil
		}
		return r.finishS3Restore(ctx, instance, pod)
	}

	restored, err := r.databaseFileExists(ctx, instance.Namespace, pod.Name, s3RestoredMarker)
	if err != nil {
		return fmt.Errorf("failed to check for %s: %w", s3RestoredMarker, err)
	}
	if !restored {
		return nil
	}
	if err := r.execInPod(ctx, instance.Namespace, pod.Name, []string{"rm", "-f", s3RestoredMarker}); err != nil {
		return fmt.Errorf("failed to remove %s: %w", s3RestoredMarker, err)
	}
	if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to restart the Firebird pod: %w", err)
	}
	logf.FromContext(ctx).Info("Restarted the Firebird pod to restore new databases from S3", "pod", pod.Name)
	return waiting("Restarting the Firebird pod to restore new databases from S3")
}

// podReady reports whether pod's Ready condition is true; false for no pod.
func podReady(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// finishS3RestoreOf runs finishS3Restore on the pod named podName.
func (r *InstanceReconciler) finishS3RestoreOf(ctx context.Context, instance *kubebirdv1.Instance, podName string) error {
	pod := &corev1.Pod{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: instance.Namespace, Name: podName}, pod); err != nil {
		return fmt.Errorf("failed to get Firebird pod: %w", err)
	}
	return r.finishS3Restore(ctx, instance, pod)
}

// finishS3Restore runs once every pending database has been restored (or
// created) without a local destination, or right away when none is
// pending: it deletes the base backups the backup-restore initContainer
// restored into the emptyDir, which no longer serve any purpose but take
// up the node's disk, leaves s3RestoredMarker on the primary volume, so a
// later start of the pod doesn't restore them again, and annotates the pod
// with s3RestoredAnnotationKey. Until then, a restarted pod restores them
// again, so a database whose restore failed is still restored rather than
// created empty.
func (r *InstanceReconciler) finishS3Restore(ctx context.Context, instance *kubebirdv1.Instance, pod *corev1.Pod) error {
	script := fmt.Sprintf("rm -rf %q && touch %q", instanceBackupDir(), s3RestoredMarker)
	if err := r.execInPod(ctx, instance.Namespace, pod.Name, []string{"sh", "-c", script}); err != nil {
		return fmt.Errorf("failed to clean up the backups restored from S3: %w", err)
	}
	patch := client.MergeFrom(pod.DeepCopy())
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[s3RestoredAnnotationKey] = "true"
	if err := r.Patch(ctx, pod, patch); err != nil {
		return fmt.Errorf("failed to annotate the Firebird pod as restored: %w", err)
	}
	logf.FromContext(ctx).Info("Finished restoring from S3", "pod", pod.Name)
	return nil
}
