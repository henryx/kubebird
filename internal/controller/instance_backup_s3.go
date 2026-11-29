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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// With a local destination too, the local backup volume stays the staging
// area for every backup: the Firebird server (scheduled backups) and gbak
// (delete-time and upgrade backups) only write to a filesystem, and the
// firebirdsql/firebird image ships no S3 client. An s3 destination then
// adds an AWS CLI container, running spec.backup.destinations[].s3.image,
// after each of them, that syncs the directory just written into the
// bucket as plain objects, under the same relative names:
// "<prefix>/<frequency>/<database>-<timestamp>.fbk",
// "<prefix>/base/<database>.fbk", and so on. Without a local destination,
// backups are streamed into the bucket instead (see
// instance_backup_s3_stream.go). Either way, an AWS CLI initContainer in
// the StatefulSet restores "<prefix>/base" into the backup volume before
// security-database-init (see s3BootstrapScript).
const (
	// defaultAWSCLIImage is the AWS CLI image used when the s3 destination
	// doesn't set one. It's Amazon Linux based, with bash and GNU
	// coreutils, sed and awk, but no gzip.
	defaultAWSCLIImage = "amazon/aws-cli:2.42.6"

	// binAWS is the AWS CLI's command in its image.
	binAWS = "aws"

	// awsConfigFile is the AWS CLI configuration file every script writes
	// first (see s3SetupScript), pointed at by AWS_CONFIG_FILE: a writable
	// path in every image that runs the AWS CLI.
	awsConfigFile = "/tmp/.kubebird-aws-config"

	// awsDefaultRegion is the region the AWS CLI signs requests for when
	// the s3 destination sets none: S3 itself redirects a request to a
	// bucket in another region, and S3-compatible stores mostly accept it.
	awsDefaultRegion = "us-east-1"

	// s3MultipartChunkSize and s3MaxConcurrentRequests bound uploads: a
	// stream of unknown size (see instance_backup_s3_stream.go) is split
	// into parts of s3MultipartChunkSize, each buffered in memory, at
	// most s3MaxConcurrentRequests at once, and an object can have at most
	// 10000 parts, so a streamed backup can be up to 1.25 TiB.
	s3MultipartChunkSize    = "128MB"
	s3MaxConcurrentRequests = 2

	// s3AccessKeyIDKey and s3SecretAccessKeyKey are the keys of
	// spec.backup.destinations[].s3.credentials.secretRef, exposed under
	// the same names as environment variables, which the AWS CLI reads.
	s3AccessKeyIDKey     = "AWS_ACCESS_KEY_ID"
	s3SecretAccessKeyKey = "AWS_SECRET_ACCESS_KEY"

	// uploadContainerName names the AWS CLI container that copies a backup
	// into the bucket, in the scheduled backup Jobs and the delete-time
	// backup Pod.
	uploadContainerName = "upload"

	// backupRestoreInitContainerName names the StatefulSet's AWS CLI
	// initContainer that restores the base directory from the bucket (see
	// s3BootstrapScript), before security-database-init.
	backupRestoreInitContainerName = "backup-restore"

	// s3PartialSuffix marks an object still being uploaded by a streaming
	// backup (see streamingFunctionsScript): it only gets its final name
	// once the whole backup made it, so a truncated one never looks like a
	// good backup. Never restored, and pruned like a backup once expired.
	s3PartialSuffix = ".partial"

	// firebirdVersionMetadata is the object metadata key
	// ("x-amz-meta-firebird-version") recording the Firebird version an
	// object's backup was taken with, e.g. "4.0.3".
	firebirdVersionMetadata = "Firebird-Version"

	// s3RestoreDirName is the backup volume's directory s3BootstrapScript
	// downloads the base backups into, before moving it into place as the
	// base directory, so a failed download never leaves a partial one.
	s3RestoreDirName = ".base-restore"
)

// s3Destination returns the instance's s3 backup destination, or nil when
// it has none or spec.backup.enabled is false. The CRD only allows a
// single s3 entry.
func s3Destination(instance *kubebirdv1.Instance) *kubebirdv1.S3BackupSpec {
	if !instance.Spec.Backup.Enabled {
		return nil
	}
	for _, d := range instance.Spec.Backup.Destinations {
		if d.S3 != nil {
			return d.S3
		}
	}
	return nil
}

// s3SecretNames returns the Secrets the instance's s3 destination reads,
// so the Secret watch (see SetupWithManager) reconciles the Instance once
// one of them is created or changed.
func s3SecretNames(instance *kubebirdv1.Instance) []string {
	s3 := s3Destination(instance)
	if s3 == nil || s3.Credentials.SecretRef == "" {
		return nil
	}
	return []string{s3.Credentials.SecretRef}
}

// awsCLIImage returns the image of the AWS CLI containers.
func awsCLIImage(s3 *kubebirdv1.S3BackupSpec) string {
	if s3.Image != "" {
		return s3.Image
	}
	return defaultAWSCLIImage
}

// s3EndpointURL returns the s3 destination's endpoint as the URL the AWS
// CLI expects (AWS_ENDPOINT_URL): HTTPS unless the endpoint says http://,
// and "" for AWS S3 itself, which the AWS CLI then picks by region.
func s3EndpointURL(s3 *kubebirdv1.S3BackupSpec) string {
	endpoint := strings.TrimSuffix(s3.Endpoint, "/")
	switch {
	case endpoint == "":
		return ""
	case strings.HasPrefix(endpoint, "http://"), strings.HasPrefix(endpoint, "https://"):
		return endpoint
	default:
		return "https://" + endpoint
	}
}

// s3Prefix returns the s3 destination's prefix inside the bucket,
// "<namespace>/<name>" of the Instance unless set.
func s3Prefix(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec) string {
	if prefix := strings.Trim(s3.Prefix, "/"); prefix != "" {
		return prefix
	}
	return instance.Namespace + "/" + instance.Name
}

// s3KeyPrefix returns the key prefix of dir (e.g. "hour" or "base") under
// the s3 destination's prefix, with a trailing slash, e.g.
// "namespace/name/hour/".
func s3KeyPrefix(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, dir string) string {
	return path.Join(s3Prefix(instance, s3), dir) + "/"
}

// s3URI returns the S3 URI of dir under the s3 destination's prefix, e.g.
// "s3://bucket/namespace/name/hour".
func s3URI(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, dir string) string {
	return "s3://" + path.Join(s3.Bucket, s3Prefix(instance, s3), dir)
}

// awsCommand returns the command line running the AWS CLI binary bin
// (binAWS, or streamingAWSBin) against the s3 destination, before its
// subcommand: with --no-verify-ssl for insecureSkipTLSVerify, which the
// AWS CLI has no configuration setting for.
func awsCommand(bin string, s3 *kubebirdv1.S3BackupSpec) string {
	if s3.InsecureSkipTLSVerify {
		return bin + " --no-verify-ssl"
	}
	return bin
}

// awsEnv returns the AWS CLI containers' environment: its configuration
// file (see s3SetupScript), the region, the endpoint and, when
// credentials.secretRef is set, the S3 credentials from it. Without it,
// the AWS CLI uses its default credential chain: IAM roles for service
// accounts, EKS Pod Identity, EC2 instance profiles, and so on. The
// Secret's keys aren't optional: every upload must succeed, so a missing
// Secret keeps the container from starting rather than running without
// credentials.
func awsEnv(s3 *kubebirdv1.S3BackupSpec) []corev1.EnvVar {
	region := s3.Region
	if region == "" {
		region = awsDefaultRegion
	}
	env := []corev1.EnvVar{
		{Name: "AWS_CONFIG_FILE", Value: awsConfigFile},
		{Name: "AWS_DEFAULT_REGION", Value: region},
		{Name: "AWS_PAGER", Value: ""},
	}
	if endpoint := s3EndpointURL(s3); endpoint != "" {
		env = append(env, corev1.EnvVar{Name: "AWS_ENDPOINT_URL", Value: endpoint})
	}
	if s3.Credentials.SecretRef == "" {
		return env
	}
	for _, key := range []string{s3AccessKeyIDKey, s3SecretAccessKeyKey} {
		env = append(env, corev1.EnvVar{
			Name: key,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: s3.Credentials.SecretRef},
					Key:                  key,
					Optional:             ptr.To(false),
				},
			},
		})
	}
	return env
}

// awsCLIContainer returns an AWS CLI container running script, with the
// backup volume mounted at backupDataMountPath (read-only unless
// writable).
func awsCLIContainer(s3 *kubebirdv1.S3BackupSpec, name, script string, writable bool) corev1.Container {
	return corev1.Container{
		Name:  name,
		Image: awsCLIImage(s3),
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: ptr.To(false),
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Command: []string{"sh", "-c", script},
		Env:     awsEnv(s3),
		VolumeMounts: []corev1.VolumeMount{
			{Name: backupVolumeName, MountPath: backupDataMountPath, ReadOnly: !writable},
		},
	}
}

// s3SetupScript renders the shell snippet every AWS CLI script starts
// with, aws being the command line to run (see awsCommand): it writes the
// configuration file (path-style addressing for forcePathStyle, otherwise
// the AWS CLI's own choice, virtual-hosted for AWS S3 and path style for a
// custom endpoint; and the multipart limits, see s3MultipartChunkSize),
// then creates the bucket when "head-bucket" can't see it, so credentials
// that can't create buckets work with an existing one.
func s3SetupScript(aws string, s3 *kubebirdv1.S3BackupSpec) string {
	lines := []string{"[default]", "s3 ="}
	if s3.ForcePathStyle {
		lines = append(lines, "  addressing_style = path")
	}
	lines = append(lines,
		"  multipart_chunksize = "+s3MultipartChunkSize,
		fmt.Sprintf("  max_concurrent_requests = %d", s3MaxConcurrentRequests))
	quoted := make([]string, len(lines))
	for i, l := range lines {
		quoted[i] = "'" + l + "'"
	}
	return fmt.Sprintf(`printf '%%s\n' %[1]s > "$AWS_CONFIG_FILE"
if ! %[2]s s3api head-bucket --bucket %[3]q >/dev/null 2>&1; then
	%[2]s s3 mb %[4]q
fi
`, strings.Join(quoted, " "), aws, s3.Bucket, "s3://"+s3.Bucket)
}

// backupFirebirdVersion returns the Firebird version of a backup taken
// with version, as recorded in firebirdVersionMetadata: spec.version, or,
// during a major upgrade's backup, the version upgraded from. For
// spec.version, it's the version the running server reported
// (status.firebirdVersion) once detected, since spec.version is only an
// image tag (e.g. "latest").
func backupFirebirdVersion(instance *kubebirdv1.Instance, version string) string {
	if version == instance.Spec.Version && instance.Status.FirebirdVersion != "" {
		return instance.Status.FirebirdVersion
	}
	return version
}

// s3Metadata renders the --metadata argument recording version (see
// backupFirebirdVersion) on the objects the AWS CLI uploads.
func s3Metadata(version string) string {
	return fmt.Sprintf("--metadata %q", firebirdVersionMetadata+"="+version)
}

// s3ListScript renders the command listing every key under keyPrefix in
// the s3 destination's bucket, as tab-separated words ("None" when there's
// none), only those right under it when topLevel is set.
func s3ListScript(aws string, s3 *kubebirdv1.S3BackupSpec, keyPrefix string, topLevel bool) string {
	delimiter := ""
	if topLevel {
		delimiter = " --delimiter /"
	}
	return fmt.Sprintf("%s s3api list-objects-v2 --bucket %q --prefix %q%s --query 'Contents[].Key' --output text",
		aws, s3.Bucket, keyPrefix, delimiter)
}

// timestampCasePattern is a shell case pattern matching a
// scheduledBackupTimestampDate timestamp, e.g. "20261128T000000Z".
var timestampCasePattern = strings.Repeat("[0-9]", 8) + "T" + strings.Repeat("[0-9]", 6) + "Z"

// s3PruneScript renders the shell snippet deleting every object under dir
// (a frequency's directory) whose name's timestamp is older than
// retention, the same way pruneScheduledBackupsScript prunes the backup
// volume: "<database>-<timestamp>.fbk" and ".nbk" objects, compressed or
// not, and their s3PartialSuffix leftovers by their own timestamp; every
// object of a "pool-<timestamp>/" (mode.incremental) by the pool's; and
// streaming runs' ".claim-<timestamp>" objects (see s3ClaimTimestampScript).
// Anything else is never deleted. Keys are parsed with shell parameter
// expansion only, so it runs in any image. The listing is captured first,
// so a failed AWS CLI fails the script under set -e instead of pruning
// nothing. It leaves $TS alone, which the streaming scripts' EXIT trap
// still needs.
func s3PruneScript(aws string, instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, dir string, retention retentionDuration) string {
	keyPrefix := s3KeyPrefix(instance, s3, dir)
	var b strings.Builder
	fmt.Fprintf(&b, "CUTOFF=$(date -u -d %q %s)\n", retention.dateAgo(), scheduledBackupTimestampDate)
	fmt.Fprintf(&b, "LIST=$(%s)\n", s3ListScript(aws, s3, keyPrefix, false))
	fmt.Fprintf(&b, `set -f
for KEY in $LIST; do
	[ "$KEY" != None ] || continue
	KEY=${KEY#%[7]s}
	case "$KEY" in
	%[1]s*) OTS=${KEY#%[1]s} ;;
	%[2]s*/*) OTS=${KEY%%%%/*}; OTS=${OTS#%[2]s} ;;
	*/*) continue ;;
	*)
		N=${KEY%%%[3]s}
		N=${N%%.gz}
		case "$N" in
		*.fbk|*.nbk) N=${N%%.?bk}; OTS=${N##*-} ;;
		*) continue ;;
		esac
		;;
	esac
	case "$OTS" in
	%[4]s) ;;
	*) continue ;;
	esac
	if expr "$OTS" \< "$CUTOFF" >/dev/null; then
		%[5]s s3 rm --only-show-errors %[6]q/"$KEY"
		echo "Deleted expired backup "%[6]q/"$KEY"
	fi
done
set +f
`, scheduledBackupClaimPrefix, scheduledBackupPoolPrefix, s3PartialSuffix, timestampCasePattern, aws, s3URI(instance, s3, dir), keyPrefix)
	return b.String()
}

// s3UploadScript renders the scheduled backup Jobs' upload container
// script, with a local destination: it syncs the frequency's directory
// (after the backup container's own pruning) into the bucket, uploading
// only what's new or changed there, then prunes the frequency's objects
// older than its retention (see s3PruneScript). Syncing never deletes
// anything in the bucket, so a backup volume that was lost or emptied
// doesn't take the bucket's copies with it. A run of the same frequency
// still in flight (a Job created by hand next to a scheduled one) is left
// out, by its timestamp claim (see scheduledBackupUniqueTimestampScript),
// so its half-written files aren't uploaded: the next run picks them up.
// Any failure fails the Job, so it shows up like a failed backup. Every
// uploaded object records the Firebird version (see
// firebirdVersionMetadata).
func s3UploadScript(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, frequency string, retention retentionDuration) string {
	aws := awsCommand(binAWS, s3)
	dir := scheduledBackupDir(frequency)
	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString(s3SetupScript(aws, s3))
	b.WriteString("set --\n")
	fmt.Fprintf(&b, `for c in %[1]q/%[2]s*; do
	[ -e "$c" ] || continue
	T=${c##*/%[2]s}
	set -- "$@" --exclude "*-$T.*" --exclude "%[3]s$T/*"
done
`, dir, scheduledBackupClaimPrefix, scheduledBackupPoolPrefix)
	fmt.Fprintf(&b, "%s s3 sync --only-show-errors --exclude %q \"$@\" %s %q %q\n",
		aws, scheduledBackupClaimPrefix+"*", s3Metadata(backupFirebirdVersion(instance, instance.Spec.Version)), dir,
		s3URI(instance, s3, frequency))
	b.WriteString(s3PruneScript(aws, instance, s3, frequency, retention))
	return b.String()
}

// s3BaseUploadScript renders the delete-time backup Pod's upload
// container script: it syncs the base directory into "<prefix>/base",
// replacing every object whose backup changed and never deleting any, so
// the security database backups of older Firebird versions stay in it
// too. Not best effort (user decision), like streamingBaseBackupScript: a
// failed upload fails the Pod, which backupDatabasesOffline deletes and
// recreates, so the deletion, or a major upgrade's BackingUp stage, waits
// until the upload succeeds, even though the backup is safe on the backup
// volume; each retry runs gbak again too, since the same Pod does both.
// Setting backupOnDelete to false, or removing the s3 entry, gets a
// deletion past it. version is the Firebird version the backup was taken
// with (see backupFirebirdVersion).
func s3BaseUploadScript(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec, version string) string {
	aws := awsCommand(binAWS, s3)
	return "set -e\n" + s3SetupScript(aws, s3) +
		fmt.Sprintf("%s s3 sync --only-show-errors %s %q %q\n",
			aws, s3Metadata(backupFirebirdVersion(instance, version)), instanceBackupDir(), s3URI(instance, s3, backupBaseDirName)) +
		`echo "Uploaded the backup to S3"` + "\n"
}

// s3BootstrapScript renders the StatefulSet's backup-restore
// initContainer script, which restores "<prefix>/base" into the backup
// volume's base directory, so security-database-init and
// restoreDatabaseIfBackedUp find the backups as if they had been there all
// along. With a local destination, it only runs when the base directory
// is empty or missing (a new Instance, or the backup volume was lost),
// and never touches one that already holds something, which is always at
// least as recent as the bucket's copy of it. Without one (see
// s3Streaming), the backup volume is a fresh emptyDir on every start, so
// it runs whenever the primary volume hasn't been restored yet, i.e. holds
// no s3RestoredMarker (see finishS3Restore).
//
// The objects are downloaded into s3RestoreDirName first, leaving out any
// s3PartialSuffix one, and only moved into place as the base directory
// once all of them are there, so a failed download (retried along with
// the init container) never leaves a partial base directory that a local
// destination would then never restore again. Failing here (e.g. the
// endpoint is unreachable) fails the pod's start, rather than starting
// fresh databases where a restore was due: the listing is captured into a
// variable first, so a failed AWS CLI isn't mistaken for an empty bucket.
// The prefix can point at another Instance's backups (see
// S3BackupSpec.Prefix).
func s3BootstrapScript(instance *kubebirdv1.Instance, s3 *kubebirdv1.S3BackupSpec) string {
	aws := awsCommand(binAWS, s3)
	base := instanceBackupDir()
	restore := path.Join(backupDataMountPath, s3RestoreDirName)
	var b strings.Builder
	b.WriteString("set -e\n")
	if s3Streaming(instance) {
		fmt.Fprintf(&b, `if [ -e %q ]; then
	echo "The primary volume was already restored; not restoring from S3"
	exit 0
fi
`, s3RestoredMarker)
	} else {
		fmt.Fprintf(&b, `if [ -n "$(ls -A %q 2>/dev/null)" ]; then
	echo "The backup volume already holds backups; not restoring from S3"
	exit 0
fi
`, base)
	}
	b.WriteString(s3SetupScript(aws, s3))
	fmt.Fprintf(&b, `LIST=$(%[1]s)
case "$LIST" in
""|None)
	echo "S3 holds no backup to restore"
	exit 0
	;;
esac
echo "Restoring the backups from S3"
rm -rf %[2]q
mkdir -p %[2]q
%[3]s s3 sync --only-show-errors --exclude %[4]q %[5]q %[2]q
rm -rf %[6]q
mv %[2]q %[6]q
`, s3ListScript(aws, s3, s3KeyPrefix(instance, s3, backupBaseDirName), false), restore, aws,
		"*"+s3PartialSuffix, s3URI(instance, s3, backupBaseDirName), base)
	return b.String()
}

// reconcileS3Secrets ensures the credentials Secret the s3 destination
// reads, when set, exists. Unlike a user's Secret, Kubebird never creates
// it: it holds credentials only the user can provide.
func (r *InstanceReconciler) reconcileS3Secrets(ctx context.Context, instance *kubebirdv1.Instance) error {
	s3 := s3Destination(instance)
	if s3 == nil || s3.Credentials.SecretRef == "" {
		return nil
	}
	name := s3.Credentials.SecretRef
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: instance.Namespace}, &corev1.Secret{}); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("secret %q specified in spec.backup.destinations[].s3.credentials.secretRef not found", name)
		}
		return fmt.Errorf("failed to get S3 credentials Secret %q: %w", name, err)
	}
	return nil
}
