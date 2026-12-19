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
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// binFbsvcmgr is the Firebird Services API client used by
// spec.backup.retention's scheduled backups: its -action_backup runs a
// gbak backup inside the instance's own already-running server, so it
// works on databases that server has open, unlike a local gbak run from
// the Job. gbak reads the database within a single snapshot transaction,
// so, confirmed against the actual 3.0.14 and 4.0.3 images, it never puts
// the database into physical backup mode (MON$BACKUP_STATE stays 0), and
// concurrent writes and even DDL go on unaffected. Several backups of the
// same database can run at once, too. See scheduledBackupScript.
const binFbsvcmgr = "fbsvcmgr"

// Names of every spec.backup.retention field, matching backupFrequency's
// own "name" values and the RetentionSpec field they read from.
const (
	backupFrequencyHour  = "hour"
	backupFrequencyDay   = "day"
	backupFrequencyWeek  = "week"
	backupFrequencyMonth = "month"
	backupFrequencyYear  = "year"
)

// scheduledBackupTimestampDate is the "date -u" format of the UTC
// timestamp every scheduled backup file name carries
// ("<database>-<timestamp>.fbk[.gz]"). scheduledBackupScript renders both
// the run's own timestamp and its retention cutoff with it: being fixed
// width and most-significant-first, two such timestamps compare
// correctly as plain strings, so pruning needs no date parsing beyond
// GNU date's own "<n> <unit> ago".
const scheduledBackupTimestampDate = "+%Y%m%dT%H%M%SZ"

// scheduledBackupTimestampSedPattern extracts the timestamp from a
// scheduled backup file name (compressed or not), matching
// scheduledBackupTimestampDate's output; a file not following that naming
// yields nothing, so pruning never touches it. It matches the ".nbk"
// files written by Kubebird 0.3.1 and earlier too, so those still expire
// under the same retention as the ".fbk" files that replaced them.
const scheduledBackupTimestampSedPattern = `s/.*-\([0-9]\{8\}T[0-9]\{6\}Z\)\.[fn]bk\(\.gz\)\{0,1\}$/\1/p`

// scheduledBackupLockPath is the lock file every physical (nbackup)
// scheduled backup run holds (via flock) for its whole run, at the backup
// volume's root so it's shared by every frequency's CronJob. Unlike gbak,
// the server rejects a second -action_nbak on a database still locked by
// the first ("Database is already in the physical backup mode"), and
// different frequencies (or a Job created by hand next to a scheduled one)
// can run at the same time. flock works across those Jobs' pods since
// they're all scheduled onto the Firebird pod's own node (see
// firebirdNodeTopologyKey) and so share one kernel mount of the
// ReadWriteOnce backup PVC, and the kernel releases the lock by itself
// when a Job's shell exits, however it exits.
var scheduledBackupLockPath = path.Join(backupDataMountPath, ".scheduled-backup.lock")

// scheduledBackupPoolPrefix names the directories mode.incremental keeps
// its backup pools in, "<frequency>/pool-<timestamp>", where <timestamp>
// is the time the pool's first run started (see incrementalBackupScript).
const scheduledBackupPoolPrefix = "pool-"

// scheduledBackupClaimPrefix names the empty file a scheduled backup run
// creates in its frequency's backup directory, ".claim-<timestamp>", to
// claim its timestamp before using it (see
// scheduledBackupUniqueTimestampScript). Development builds before
// 0.4.0 (the :dev image) created it as a directory instead; pruning
// removes either.
const scheduledBackupClaimPrefix = ".claim-"

// scheduledBackupActiveDeadline bounds how long a scheduled backup Job may
// run, counting from its start, before the Job controller kills its pod
// and marks it Failed. It guards against a hung fbsvcmgr: unbounded, a
// hung Job would make ConcurrencyPolicy Forbid skip every later run of its
// own CronJob, so that frequency's backups would stop for good with
// nothing failing visibly. With the deadline, the failure shows up and the
// next scheduled run tries again. It's deliberately generous, since
// killing a legitimately slow backup loses that period's backup, and a
// gbak backup (gzip included) of a large database can take hours.
const scheduledBackupActiveDeadline = 6 * time.Hour

// firebirdNodeTopologyKey schedules each scheduled backup Job's pod onto
// the same node as the instance's own Firebird pod (see
// mutateScheduledBackupCronJob), since the backup PVC it mounts is
// ReadWriteOnce.
const firebirdNodeTopologyKey = "kubernetes.io/hostname"

// backupFrequency describes one spec.backup.retention field: how to read
// its configured retention duration and the standard cron schedule
// (interpreted in UTC) a CronJob for it runs on.
type backupFrequency struct {
	name      string
	schedule  string
	retention func(kubebirdv1.RetentionSpec) string
}

// retentionDuration is a parsed spec.backup.retention value: amount units
// of h (hours), d (days), w (weeks), m (months) or y (years).
type retentionDuration struct {
	amount int
	unit   byte
}

// parseRetention parses a spec.backup.retention value of the form
// "<n><unit>" (see RetentionSpec). An empty value parses to the zero
// retentionDuration, i.e. disabled. The CRD's own validation pattern
// already rejects anything else, so an error here only guards against a
// value that bypassed it.
func parseRetention(value string) (retentionDuration, error) {
	if value == "" {
		return retentionDuration{}, nil
	}
	unit := value[len(value)-1]
	if !strings.ContainsRune("hdwmy", rune(unit)) {
		return retentionDuration{}, fmt.Errorf("invalid retention %q: unit must be one of h, d, w, m, y", value)
	}
	amount, err := strconv.Atoi(value[:len(value)-1])
	if err != nil || amount < 0 {
		return retentionDuration{}, fmt.Errorf("invalid retention %q: expected <n><unit>, e.g. 3d", value)
	}
	return retentionDuration{amount: amount, unit: unit}, nil
}

// enabled reports whether the retention turns its frequency on at all.
func (d retentionDuration) enabled() bool {
	return d.amount > 0
}

// dateAgo renders the retention as a GNU "date -d" relative expression,
// e.g. "3 days ago" — months and years follow the calendar rather than a
// fixed length, the same way date itself computes them.
func (d retentionDuration) dateAgo() string {
	units := map[byte]string{'h': "hours", 'd': "days", 'w': "weeks", 'm': "months", 'y': "years"}
	return fmt.Sprintf("%d %s ago", d.amount, units[d.unit])
}

// frequencyRetention returns freq's parsed retention for instance,
// treating an unparsable value as disabled.
func frequencyRetention(instance *kubebirdv1.Instance, freq backupFrequency) retentionDuration {
	d, err := parseRetention(freq.retention(instance.Spec.Backup.Retention))
	if err != nil {
		return retentionDuration{}
	}
	return d
}

// backupFrequencies lists every spec.backup.retention field, matching
// the schedule documented on RetentionSpec: hourly on the hour, daily at
// 00:00 UTC, weekly at 00:00 UTC on Sunday, monthly at 00:00 UTC on the
// 1st, yearly at 00:00 UTC on January 1st. Kubernetes interprets a
// CronJob's schedule in UTC unless a CRON_TZ prefix or spec.timeZone
// overrides it, so no explicit timezone handling is needed for the
// schedule string itself.
var backupFrequencies = []backupFrequency{
	{
		name:      backupFrequencyHour,
		schedule:  "0 * * * *",
		retention: func(r kubebirdv1.RetentionSpec) string { return r.Hour },
	},
	{
		name:      backupFrequencyDay,
		schedule:  "0 0 * * *",
		retention: func(r kubebirdv1.RetentionSpec) string { return r.Day },
	},
	{
		name:      backupFrequencyWeek,
		schedule:  "0 0 * * 0",
		retention: func(r kubebirdv1.RetentionSpec) string { return r.Week },
	},
	{
		name:      backupFrequencyMonth,
		schedule:  "0 0 1 * *",
		retention: func(r kubebirdv1.RetentionSpec) string { return r.Month },
	},
	{
		name:      backupFrequencyYear,
		schedule:  "0 0 1 1 *",
		retention: func(r kubebirdv1.RetentionSpec) string { return r.Year },
	},
}

// firebirdPodName returns the name of the single Pod the instance's
// StatefulSet manages, e.g. "test-0" — the target of this file's own
// exec call (preparing a frequency's backup directory), the same
// convention reconcileDatabases uses to exec isql into
// it.
func firebirdPodName(instance *kubebirdv1.Instance) string {
	return instance.Name + "-0"
}

// scheduledBackupCronJobName returns the name of the CronJob that runs a
// single spec.backup.retention frequency's scheduled backups, e.g.
// "test-backup-hour".
func scheduledBackupCronJobName(instance *kubebirdv1.Instance, frequency string) string {
	return fmt.Sprintf("%s-backup-%s", instance.Name, frequency)
}

// reconcileScheduledBackups ensures a CronJob exists for every
// spec.backup.retention frequency with a non-zero duration, and that none
// exists for a frequency left disabled (or when no backup destination is
// configured at all — retention has no effect without one, matching
// backupOnDelete) — reconciling both directions so turning a frequency
// back off removes its stale schedule instead of leaving it to keep
// firing. Unlike backupOnDelete, this is independent of deletion
// entirely: once created, each CronJob runs for as long as the Instance
// exists, on its own Kubernetes-managed schedule — nothing here polls or
// drives individual runs the way the deletion flow's backupDatabases
// does for its own helper Pod.
func (r *InstanceReconciler) reconcileScheduledBackups(ctx context.Context, instance *kubebirdv1.Instance) error {
	enabled := hasBackupDestination(instance)

	for _, freq := range backupFrequencies {
		name := scheduledBackupCronJobName(instance, freq.name)

		if !enabled || !frequencyRetention(instance, freq).enabled() {
			cronJob := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: instance.Namespace}}
			if err := r.Delete(ctx, cronJob); err != nil && !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to delete backup CronJob %q: %w", name, err)
			}
			continue
		}

		if err := r.reconcileScheduledBackupCronJob(ctx, instance, freq); err != nil {
			return fmt.Errorf("failed to reconcile %s backup CronJob: %w", freq.name, err)
		}
	}
	return nil
}

// reconcileScheduledBackupCronJob creates or updates the CronJob for a
// single due-to-be-enabled frequency. Before the very first time it's
// created for this Instance, it prepares that frequency's backup
// directory on the instance's own live pod (see scheduledBackupDir) —
// -action_backup writes there directly and expects it to already exist
// (see scheduledBackupScript) — since retention can be turned on for an
// already-Ready Instance at any time, long after security-database-init
// last ran, so nothing else guarantees it's there yet. Without a local
// destination, backups are streamed and nothing is written there.
func (r *InstanceReconciler) reconcileScheduledBackupCronJob(ctx context.Context, instance *kubebirdv1.Instance, freq backupFrequency) error {
	name := scheduledBackupCronJobName(instance, freq.name)
	nsName := types.NamespacedName{Name: name, Namespace: instance.Namespace}

	exists := true
	if err := r.Get(ctx, nsName, &batchv1.CronJob{}); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get backup CronJob %q: %w", name, err)
		}
		exists = false
	}

	if !exists && backupVolumeSpec(instance) != nil {
		dir := scheduledBackupDir(freq.name)
		if err := r.execInPod(ctx, instance.Namespace, firebirdPodName(instance), []string{"mkdir", "-p", dir}); err != nil {
			return fmt.Errorf("failed to create backup directory %q: %w", dir, err)
		}
	}

	cronJob := &batchv1.CronJob{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cronJob, func() error {
		return r.mutateScheduledBackupCronJob(cronJob, instance, freq)
	}); err != nil {
		return fmt.Errorf("failed to reconcile backup CronJob %q: %w", name, err)
	}
	if !exists {
		logf.FromContext(ctx).Info("Created scheduled backup CronJob", "frequency", freq.name, "schedule", freq.schedule)
	}
	return nil
}

// mutateScheduledBackupCronJob applies the desired spec to a frequency's
// backup CronJob. ConcurrencyPolicy Forbid skips a run entirely rather
// than queueing or overlapping it with one still in flight — a skipped
// run just means that period's backup waits for the next one, since
// each run names its files after its own start time rather than
// depending on the previous run's state. BackoffLimit 0 means a
// failed run isn't retried by the Job controller either, for the same
// reason: a failure this period should just wait for the next scheduled
// tick rather than the Job controller immediately re-running (and, with
// the default backoff limit of 6, re-failing) the same script.
// ActiveDeadlineSeconds (scheduledBackupActiveDeadline) keeps a hung run
// from blocking every later one forever.
func (r *InstanceReconciler) mutateScheduledBackupCronJob(cronJob *batchv1.CronJob, instance *kubebirdv1.Instance, freq backupFrequency) error {
	successfulHistory := int32(1)
	failedHistory := int32(3)
	backoffLimit := int32(0)

	backup := corev1.Container{
		Name:  containerName,
		Image: backupImage(instance),
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: ptr.To(false),
			SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Command:      []string{"sh", "-c", scheduledBackupScript(instance, freq)},
		VolumeMounts: []corev1.VolumeMount{{Name: backupVolumeName, MountPath: backupDataMountPath}},
		Env: []corev1.EnvVar{
			{
				Name: "SYSDBA_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: sysdbaSecretRefName(instance)},
						Key:                  sysdbaSecretPasswordKey,
					},
				},
			},
		},
	}
	podSpec := corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever,
		Affinity: &corev1.Affinity{
			PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
					{
						LabelSelector: &metav1.LabelSelector{MatchLabels: firebirdPodSelector(instance.Name)},
						TopologyKey:   firebirdNodeTopologyKey,
					},
				},
			},
		},
		Volumes: []corev1.Volume{
			{
				Name: backupVolumeName,
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: backupPVCName(instance)},
				},
			},
		},
		Containers: []corev1.Container{backup},
	}
	switch s3 := s3Destination(instance); {
	case s3 != nil && s3Streaming(instance):
		// No backup volume: the Job streams every backup into the
		// bucket (see streamingScheduledBackupScript), so it needs
		// neither the backup PVC nor to run on the Firebird pod's node.
		backup.Command = []string{"sh", "-c", streamingScheduledBackupScript(instance, s3, freq)}
		backup.VolumeMounts = nil
		podSpec.Affinity = nil
		podSpec.Volumes = nil
		addStreamingAWS(&podSpec, &backup, s3)
		podSpec.Containers = []corev1.Container{backup}
	case s3 != nil:
		// The backup runs first, as an initContainer, so the upload only
		// starts once it succeeded, and a failed backup fails the Job
		// without uploading anything (see s3UploadScript).
		podSpec.InitContainers = []corev1.Container{backup}
		podSpec.Containers = []corev1.Container{
			awsCLIContainer(s3, uploadContainerName,
				s3UploadScript(instance, s3, freq.name, frequencyRetention(instance, freq)), false),
		}
	}

	cronJob.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	cronJob.Spec = batchv1.CronJobSpec{
		Schedule:                   freq.schedule,
		ConcurrencyPolicy:          batchv1.ForbidConcurrent,
		SuccessfulJobsHistoryLimit: &successfulHistory,
		FailedJobsHistoryLimit:     &failedHistory,
		JobTemplate: batchv1.JobTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{Labels: withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))},
			Spec: batchv1.JobSpec{
				BackoffLimit:          &backoffLimit,
				ActiveDeadlineSeconds: ptr.To(int64(scheduledBackupActiveDeadline.Seconds())),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))},
					Spec:       podSpec,
				},
			},
		},
	}
	return controllerutil.SetControllerReference(instance, cronJob, r.Scheme)
}

// backupServiceConnection returns the Services API connection string
// fbsvcmgr uses to reach the instance's own already-running server over
// the network, through its Service, e.g. "test/3050:service_mgr" —
// resolved by short name, since the backup CronJob's Job runs in the
// same namespace as the Service.
func backupServiceConnection(instance *kubebirdv1.Instance) string {
	port := instance.Spec.Service.Port
	if port == 0 {
		port = firebirdPort
	}
	return fmt.Sprintf("%s/%d:service_mgr", instance.Name, port)
}

// backupSourceProbeTimeout is how many seconds backupSourceScript gives a
// replica to answer before backing up from the primary instead. The probe
// is killed rather than terminated, since a connection through "<name>-ro"
// to a replica that just went away can get no answer at all, and isql was
// found to ignore SIGTERM while connecting to such an address (on the
// 4.0.3 and 5.0.4 images, see "Sync replication" in
// docs/design/testing.md); fbsvcmgr uses the same client library. Against
// a paused replica, the probe was killed after 10 seconds and the run
// backed up from the primary.
const backupSourceProbeTimeout = 10

// backupFromReplica reports whether a frequency's runs take their backups
// from a replica (spec.backup.source replica): only with replicas to take
// them from (spec.replicas above 0), and only gbak ones, as the CRD
// requires (nbackup on a replica records a level 0 in the replica's own
// RDB$BACKUP_HISTORY, which a reseed discards).
func backupFromReplica(instance *kubebirdv1.Instance) bool {
	return instance.Spec.Backup.Source == kubebirdv1.BackupSourceReplica && replicationEnabled(instance) &&
		instance.Spec.Backup.Mode.Type != kubebirdv1.BackupModePhysical
}

// replicaBackupServiceConnection is backupServiceConnection for the
// replicas: their "<name>-ro" Service, which only routes to ready, seeded
// replicas, on spec.replication.service.port (3050 by default).
func replicaBackupServiceConnection(instance *kubebirdv1.Instance) string {
	port := instance.Spec.Replication.Service.Port
	if port == 0 {
		port = firebirdPort
	}
	return fmt.Sprintf("%s/%d:service_mgr", replicaReadOnlyServiceName(instance), port)
}

// backupSourceScript renders the snippet that sets $CONN, the Services
// API connection a run backs up through when backupFromReplica: the
// replicas' (replicaBackupServiceConnection) if one answers within
// backupSourceProbeTimeout seconds, else the primary's
// (backupServiceConnection), so a run with no replica ready still takes
// its backups. The choice is made once, as the run starts: a replica that
// fails during a backup fails the run, without trying the primary.
// Expects $SYSDBA_PASSWORD to be set.
func backupSourceScript(instance *kubebirdv1.Instance) string {
	replica := replicaBackupServiceConnection(instance)
	return fmt.Sprintf(`if timeout -s KILL %[1]d %[2]s %[3]s %[4]s %[5]s %[6]s "$SYSDBA_PASSWORD" -info_server_version >/dev/null 2>&1; then
	CONN=%[3]s
	echo "Backing up from a replica, through %[3]s"
else
	CONN=%[7]s
	echo "No replica answered through %[3]s: backing up from the primary"
fi
`, backupSourceProbeTimeout, binFbsvcmgr, replica, flagUser, sysdbaUsername, flagPassword,
		backupServiceConnection(instance))
}

// scheduledBackupDir returns the backup volume's subdirectory for a
// given spec.backup.retention frequency's scheduled backups, e.g.
// "/var/lib/firebird/backup/hour" — a sibling of instanceBackupDir's
// fixed "base" subdirectory used by the unrelated delete-time gbak
// backup, so the two never collide. Since this path is also where the
// live firebird container has the backup volume mounted (mutateStatefulSet,
// whenever backupVolumeSpec is non-nil), it's what -action_backup's own
// -bkp_file argument resolves against too — see scheduledBackupScript.
func scheduledBackupDir(frequency string) string {
	return path.Join(backupDataMountPath, frequency)
}

// scheduledBackupScript renders the shell script each of a frequency's
// CronJob-spawned Jobs runs: a gbak backup of every database in
// instance.Status.Databases via fbsvcmgr's -action_backup against the
// instance's own live server (backupServiceConnection). Both -dbname and
// -bkp_file are resolved by the server itself, not by the Job, so each
// backup lands directly in the backup volume as already mounted into the
// live firebird container, without the pod ever stopping (unlike
// backupDatabasesOffline's delete-time backup, which runs gbak locally and
// so needs the server stopped first). Every file name carries the run's
// own UTC timestamp ($TS), so runs never overwrite each other's backups.
//
// Runs need no serializing: ConcurrencyPolicy Forbid only keeps a single
// CronJob from overlapping with itself, and different frequencies
// routinely fire at the same instant (e.g. hourly and daily at 00:00 UTC),
// but confirmed against the actual image that concurrent -action_backup
// calls on the same database all succeed, unlike the nbackup-based
// -action_nbak Kubebird 0.3.1 and earlier used. The only thing two runs
// must not share is $TS, which two runs of the *same* frequency can get
// when they start within the same second — a Job created from the CronJob
// by hand ("kubectl create job --from") next to a scheduled one, which
// Forbid doesn't cover — so each run claims its timestamp first (see
// scheduledBackupUniqueTimestampScript).
//
// When spec.backup.mode.type is physical, every run takes an nbackup
// (-action_nbak) backup instead, "<database>-$TS.nbk", holding
// scheduledBackupLockPath throughout, since concurrent nbackup runs on one
// database fail; with spec.backup.mode.incremental, runs build up
// level 0 + level 1 pools instead (see incrementalBackupScript).
//
// When spec.backup.compress is true, each backup is gzip-compressed to
// ".fbk.gz" right after fbsvcmgr writes it (fbsvcmgr has no compression
// option of its own), through the Job's own mount of the backup PVC —
// gzip being the only compressor the firebirdsql/firebird image ships.
//
// Once every backup has succeeded, the script prunes the frequency's own
// backup directory (see pruneScheduledBackupsScript) through the Job's
// own mount of the backup PVC. Since it runs under set -e, a failed
// backup exits before pruning, so a run that couldn't take a new backup
// never deletes the older ones either.
//
// Deliberately excludes the security database: unlike spec.databases,
// confirmed against the actual image that the Services API refuses it
// while the server has it open ("no permission for remote access to
// database"), and a local backup conflicts with the live server ("Database
// already opened with engine instance, incompatible with current") — the
// same dual restriction backupDatabasesOffline works around by stopping
// the pod first (see "Backup-and-release on deletion" in
// docs/design/reconcile-flow.md), which this live, zero-downtime
// scheduled flow can't do. The security database therefore stays covered
// only by that delete-time backup; a set -e failure on every single
// scheduled run (as attempting it here would cause) would be worse than
// not attempting it at all.
func scheduledBackupScript(instance *kubebirdv1.Instance, freq backupFrequency) string {
	conn := backupServiceConnection(instance)
	dir := scheduledBackupDir(freq.name)
	retention := frequencyRetention(instance, freq)
	mode := instance.Spec.Backup.Mode

	var b strings.Builder
	b.WriteString("set -e\n")
	if mode.Type == kubebirdv1.BackupModePhysical {
		fmt.Fprintf(&b, "exec 9>%q\n", scheduledBackupLockPath)
		b.WriteString("flock 9\n")
	}
	b.WriteString(scheduledBackupUniqueTimestampScript(dir))
	fromReplica := backupFromReplica(instance)
	if fromReplica {
		b.WriteString(backupSourceScript(instance))
	}

	if mode.Type == kubebirdv1.BackupModePhysical && mode.Incremental {
		b.WriteString(incrementalBackupScript(instance, dir, retention))
		b.WriteString(pruneScheduledBackupsScript(dir, retention))
		return b.String()
	}

	for _, name := range instance.Status.Databases {
		serverDBPath := path.Join(primaryDataMountPath, name)
		if mode.Type == kubebirdv1.BackupModePhysical {
			dst := fmt.Sprintf("%s/%s-$TS.nbk", dir, strings.TrimSuffix(name, ".fdb"))
			b.WriteString(nbackupCommand(conn, serverDBPath, 0, strconv.Quote(dst), ""))
			writeGzip(&b, instance, "", strconv.Quote(dst))
			continue
		}
		dst := fmt.Sprintf("%s/%s-$TS.fbk", dir, strings.TrimSuffix(name, ".fdb"))
		if fromReplica {
			writeReplicaBackup(&b, serverDBPath, dst)
		} else {
			fmt.Fprintf(&b, "%s %s %s %s %s \"$SYSDBA_PASSWORD\" -action_backup -dbname %q -bkp_file %q\n",
				binFbsvcmgr, conn, flagUser, sysdbaUsername, flagPassword, serverDBPath, dst)
		}
		writeGzip(&b, instance, "", strconv.Quote(dst))
	}

	b.WriteString(pruneScheduledBackupsScript(dir, retention))
	b.WriteString(pruneExpiredPoolsScript(dir))
	return b.String()
}

// writeReplicaBackup appends scheduledBackupScript's backup of the
// server-side database dbPath when backupFromReplica. A replica has no
// backup volume to write into, so the server can't write the backup
// itself, as -action_backup's -bkp_file has it do on the primary: gbak
// streams it to the Job's stdout instead (confirmed against the 4.0.3 and
// 5.0.4 images on a read-only replica, sync and async, see
// "Scheduled backups from a replica" in docs/design/replication.md), into
// dst on the Job's own mount of the backup volume. A failed gbak leaves
// a truncated file, deleted before the script fails so that nothing
// mistakes it for a backup. Expects $CONN (see backupSourceScript) and
// $SYSDBA_PASSWORD to be set.
func writeReplicaBackup(b *strings.Builder, dbPath, dst string) {
	fmt.Fprintf(b, "if ! %s -backup -se \"$CONN\" %q %s %s %s %s \"$SYSDBA_PASSWORD\" > %q; then\n\trm -f %q\n\texit 1\nfi\n",
		binGbak, dbPath, streamingGbakStdout, flagUser, sysdbaUsername, flagPassword, dst, dst)
}

// nbackupCommand renders the fbsvcmgr call taking a level nbackup
// (-action_nbak) of the server-side database dbPath into dst, an
// already-quoted shell word resolved by the server too, followed by any
// extra fbsvcmgr arguments.
func nbackupCommand(conn, dbPath string, level int, dst, extra string) string {
	return fmt.Sprintf("%s %s %s %s %s \"$SYSDBA_PASSWORD\" -action_nbak -nbk_level %d -dbname %q -nbk_file %s%s\n",
		binFbsvcmgr, conn, flagUser, sysdbaUsername, flagPassword, level, dbPath, dst, extra)
}

// nbackupCleanHistoryArgs are the fbsvcmgr arguments incrementalBackupScript
// adds to every level 0 backup it takes, on servers that support them (see
// canCleanBackupHistory): once the backup is done, the server deletes every
// row of the database's RDB$BACKUP_HISTORY but the newest, i.e. the level 0
// just taken. That's the only one later level 1 backups are based on, and
// the backups of the pools deleted along with it are of no further use, so
// the history doesn't keep growing by a row per run for as long as the
// database lives. Confirmed against the actual 4.0.3 image that a level 1
// backup works right after.
const nbackupCleanHistoryArgs = " -nbk_clean_history -nbk_keep_rows 1"

// canCleanBackupHistory reports whether the instance's server supports
// nbackupCleanHistoryArgs, i.e. its detected version (status.firebirdVersion)
// is Firebird 4.0 or later. Firebird 3.0 has neither the Services API
// option nor any other way to do it: confirmed against the actual 3.0.14
// image, even SYSDBA gets "DELETE operation is not allowed for system
// table RDB$BACKUP_HISTORY". Until the version is detected, the history is
// left alone; detecting it updates status, whose reconcile then re-renders
// the CronJob.
func canCleanBackupHistory(instance *kubebirdv1.Instance) bool {
	major, _, _ := strings.Cut(instance.Status.FirebirdVersion, ".")
	n, err := strconv.Atoi(major)
	return err == nil && n >= 4
}

// writeGzip appends gzip-compressing dst, an already-quoted shell word,
// indented by indent, when spec.backup.compress is true.
func writeGzip(b *strings.Builder, instance *kubebirdv1.Instance, indent, dst string) {
	if instance.Spec.Backup.Compress {
		fmt.Fprintf(b, "%sgzip -f %s\n", indent, dst)
	}
}

// incrementalBackupScript renders the part of scheduledBackupScript that
// takes spec.backup.mode.incremental's nbackup backups into the
// frequency's current pool, "<dir>/pool-<timestamp>" (the newest one by
// name): a database with no level 0 there yet ("<database>-level0.nbk")
// gets one, every other database a level 1 backup relative to it
// ("<database>-level1-$TS.nbk"). A new pool, "<dir>/pool-$TS", is started
// instead when there is none yet, when the current one's level 0 is
// older than retention, or when a database's latest level 0 in its own
// RDB$BACKUP_HISTORY (queried with isql) isn't the one in the pool:
// Firebird always bases a level 1 backup on that latest level 0, so the
// level 1 backup would be useless with the pool's own (e.g. after the
// database was restored from a gbak backup, which has no backup history,
// so a level 1 backup would even fail outright). Only once every backup of
// the run has succeeded are all other pools deleted; under set -e, a
// failed run leaves them alone, and the next run carries on with whatever
// the new pool already holds. On Firebird 4.0 and later, every level 0
// backup also prunes the database's backup history down to itself (see
// nbackupCleanHistoryArgs). Expects $TS and $SYSDBA_PASSWORD to be set.
func incrementalBackupScript(instance *kubebirdv1.Instance, dir string, retention retentionDuration) string {
	conn := backupServiceConnection(instance)
	port := instance.Spec.Service.Port
	if port == 0 {
		port = firebirdPort
	}
	level0Extra := ""
	if canCleanBackupHistory(instance) {
		level0Extra = nbackupCleanHistoryArgs
	}

	var b strings.Builder
	fmt.Fprintf(&b, "POOL_CUTOFF=$(date -u -d %q %s)\n", retention.dateAgo(), scheduledBackupTimestampDate)
	b.WriteString("POOL=\n")
	b.WriteString("POOL_TS=\n")
	fmt.Fprintf(&b, "for p in %q/%s*; do\n", dir, scheduledBackupPoolPrefix)
	b.WriteString("  [ -d \"$p\" ] || continue\n")
	fmt.Fprintf(&b, "  PTS=$(basename \"$p\" | sed -n 's/^%s\\([0-9]\\{8\\}T[0-9]\\{6\\}Z\\)$/\\1/p')\n", scheduledBackupPoolPrefix)
	b.WriteString("  [ -n \"$PTS\" ] || continue\n")
	b.WriteString("  POOL=$p\n")
	b.WriteString("  POOL_TS=$PTS\n")
	b.WriteString("done\n")
	b.WriteString("NEW=\n")
	b.WriteString("if [ -z \"$POOL\" ] || expr \"$POOL_TS\" \\< \"$POOL_CUTOFF\" >/dev/null; then\n")
	b.WriteString("  NEW=1\n")
	b.WriteString("fi\n")
	for _, name := range instance.Status.Databases {
		level0 := fmt.Sprintf("\"$POOL\"/%q", strings.TrimSuffix(name, ".fdb")+"-level0.nbk")
		dbConn := fmt.Sprintf("%s/%d:%s", instance.Name, port, path.Join(primaryDataMountPath, name))
		fmt.Fprintf(&b, "if [ -z \"$NEW\" ] && { [ -e %[1]s ] || [ -e %[1]s.gz ]; }; then\n", level0)
		fmt.Fprintf(&b, "  LAST=$(printf '%%s\\n' 'SET HEADING OFF;' 'SELECT FIRST 1 RDB$FILE_NAME FROM RDB$BACKUP_HISTORY WHERE RDB$BACKUP_LEVEL = 0 ORDER BY RDB$BACKUP_ID DESC;' | %s -q %s %s %s \"$SYSDBA_PASSWORD\" %q | awk 'NF { print $1; exit }')\n",
			binIsql, flagUser, sysdbaUsername, flagPassword, dbConn)
		fmt.Fprintf(&b, "  [ \"$LAST\" = %s ] || NEW=1\n", level0)
		b.WriteString("fi\n")
	}
	b.WriteString("if [ -n \"$NEW\" ]; then\n")
	fmt.Fprintf(&b, "  POOL=%q/%s\"$TS\"\n", dir, scheduledBackupPoolPrefix)
	b.WriteString("  mkdir \"$POOL\"\n")
	b.WriteString("  echo \"Started backup pool $POOL\"\n")
	b.WriteString("fi\n")
	for _, name := range instance.Status.Databases {
		db := strings.TrimSuffix(name, ".fdb")
		serverDBPath := path.Join(primaryDataMountPath, name)
		level0 := fmt.Sprintf("\"$POOL\"/%q", db+"-level0.nbk")
		level1 := fmt.Sprintf("\"$POOL\"/%q\"$TS\".nbk", db+"-level1-")
		fmt.Fprintf(&b, "if [ -e %[1]s ] || [ -e %[1]s.gz ]; then\n", level0)
		b.WriteString("  " + nbackupCommand(conn, serverDBPath, 1, level1, ""))
		writeGzip(&b, instance, "  ", level1)
		b.WriteString("else\n")
		b.WriteString("  " + nbackupCommand(conn, serverDBPath, 0, level0, level0Extra))
		writeGzip(&b, instance, "  ", level0)
		b.WriteString("fi\n")
	}
	fmt.Fprintf(&b, "for p in %q/%s*; do\n", dir, scheduledBackupPoolPrefix)
	b.WriteString("  [ -d \"$p\" ] && [ \"$p\" != \"$POOL\" ] || continue\n")
	b.WriteString("  rm -rf \"$p\"\n")
	b.WriteString("  echo \"Deleted backup pool $p\"\n")
	b.WriteString("done\n")
	return b.String()
}

// scheduledBackupUniqueTimestampScript renders the shell snippet that sets
// $TS to a UTC timestamp (scheduledBackupTimestampDate) no other run of the
// same frequency uses — factored out of scheduledBackupScript so it can be
// exercised directly against a real temporary directory in tests. A run
// claims the current timestamp by creating the file dir/.claim-$TS with a
// noclobber ("set -C") redirection, which the shell itself opens with
// O_EXCL, so of several runs starting within the same second only one gets
// it. It deliberately doesn't use "mkdir": the uutils coreutils mkdir
// (Ubuntu 26.04's default) reports success to every one of several
// processes racing to create the same directory, letting two runs share a
// timestamp and one's EXIT trap remove the other's claim. It also skips a
// timestamp a backup file (or mode.incremental pool, or level 1 backup in
// one) in dir already carries, left by a run that finished within the same
// second it started and has dropped its claim since. Whenever either check
// fails, it waits a second and tries the next timestamp. The claim is
// removed when the script exits; one left behind by a killed run is pruned
// along with expired backups (see pruneScheduledBackupsScript).
func scheduledBackupUniqueTimestampScript(dir string) string {
	claim := fmt.Sprintf("%s/%s\"$TS\"", strconv.Quote(dir), scheduledBackupClaimPrefix)
	var b strings.Builder
	b.WriteString("while :; do\n")
	fmt.Fprintf(&b, "  TS=$(date -u %s)\n", scheduledBackupTimestampDate)
	fmt.Fprintf(&b, "  if (set -C; : > %s) 2>/dev/null; then\n", claim)
	b.WriteString("    USED=\n")
	fmt.Fprintf(&b, "    for f in %[1]q/*-\"$TS\".[fn]bk* %[1]q/%[2]s\"$TS\" %[1]q/%[2]s*/*-\"$TS\".nbk*; do\n", dir, scheduledBackupPoolPrefix)
	b.WriteString("      if [ -e \"$f\" ]; then USED=1; fi\n")
	b.WriteString("    done\n")
	b.WriteString("    [ -n \"$USED\" ] || break\n")
	fmt.Fprintf(&b, "    rm -f %s\n", claim)
	b.WriteString("  fi\n")
	b.WriteString("  sleep 1\n")
	b.WriteString("done\n")
	fmt.Fprintf(&b, "trap 'rm -f %s' EXIT\n", claim)
	return b.String()
}

// pruneScheduledBackupsScript renders the shell snippet that deletes every
// scheduled backup in dir whose file name timestamp is older than
// retention, counting back from the time it runs — factored out of
// scheduledBackupScript so it can be exercised directly against a real
// temporary directory in tests. The cutoff comes from GNU date's own
// "<n> <unit> ago" (see retentionDuration.dateAgo), rendered in the same
// scheduledBackupTimestampDate format as the file names, so "expr" can
// compare the two as plain strings. Files not following the
// "<database>-<timestamp>.fbk[.gz]" naming (or the ".nbk[.gz]" naming of
// Kubebird 0.3.1 and earlier) are never deleted. Expired timestamp claims
// left behind by killed runs (see scheduledBackupUniqueTimestampScript)
// are removed the same way.
func pruneScheduledBackupsScript(dir string, retention retentionDuration) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CUTOFF=$(date -u -d %q %s)\n", retention.dateAgo(), scheduledBackupTimestampDate)
	fmt.Fprintf(&b, "for f in %[1]q/*.fbk %[1]q/*.fbk.gz %[1]q/*.nbk %[1]q/*.nbk.gz; do\n", dir)
	b.WriteString("  [ -e \"$f\" ] || continue\n")
	fmt.Fprintf(&b, "  FTS=$(basename \"$f\" | sed -n '%s')\n", scheduledBackupTimestampSedPattern)
	b.WriteString("  [ -n \"$FTS\" ] || continue\n")
	b.WriteString("  if expr \"$FTS\" \\< \"$CUTOFF\" >/dev/null; then\n")
	b.WriteString("    rm -f \"$f\"\n")
	b.WriteString("    echo \"Deleted expired backup $f\"\n")
	b.WriteString("  fi\n")
	b.WriteString("done\n")
	fmt.Fprintf(&b, "for d in %q/%s*; do\n", dir, scheduledBackupClaimPrefix)
	b.WriteString("  [ -e \"$d\" ] || continue\n")
	fmt.Fprintf(&b, "  FTS=$(basename \"$d\" | sed -n 's/^%s\\([0-9]\\{8\\}T[0-9]\\{6\\}Z\\)$/\\1/p')\n",
		strings.ReplaceAll(scheduledBackupClaimPrefix, ".", "\\."))
	b.WriteString("  [ -n \"$FTS\" ] || continue\n")
	b.WriteString("  if expr \"$FTS\" \\< \"$CUTOFF\" >/dev/null; then\n")
	b.WriteString("    rm -rf \"$d\"\n")
	b.WriteString("  fi\n")
	b.WriteString("done\n")
	return b.String()
}

// pruneExpiredPoolsScript renders the shell snippet that deletes every
// mode.incremental pool directory in dir whose timestamp is older than
// $CUTOFF (see pruneScheduledBackupsScript), so pools left behind after
// switching away from mode.incremental expire under the same retention as
// any other backup. Never used with mode.incremental itself, which
// replaces its pools as a whole instead (see incrementalBackupScript).
func pruneExpiredPoolsScript(dir string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "for p in %q/%s*; do\n", dir, scheduledBackupPoolPrefix)
	b.WriteString("  [ -d \"$p\" ] || continue\n")
	fmt.Fprintf(&b, "  PTS=$(basename \"$p\" | sed -n 's/^%s\\([0-9]\\{8\\}T[0-9]\\{6\\}Z\\)$/\\1/p')\n", scheduledBackupPoolPrefix)
	b.WriteString("  [ -n \"$PTS\" ] || continue\n")
	b.WriteString("  if expr \"$PTS\" \\< \"$CUTOFF\" >/dev/null; then\n")
	b.WriteString("    rm -rf \"$p\"\n")
	b.WriteString("    echo \"Deleted expired backup pool $p\"\n")
	b.WriteString("  fi\n")
	b.WriteString("done\n")
	return b.String()
}
