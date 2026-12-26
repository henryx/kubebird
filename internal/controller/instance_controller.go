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
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// conditionTypeAvailable reports whether the Firebird instance is up and
// serving connections.
const conditionTypeAvailable = "Available"

// secretRefIndexField indexes Instances by the Secrets their users'
// (SYSDBA and regular ones) credentials, and their s3 backup destination's
// credentials (see s3SecretNames), are read from,
// so a Secret change can be mapped back to the Instances that depend on it.
const secretRefIndexField = ".spec.authentication.secretRef"

// finalizerName lets Reconcile observe and log an Instance's deletion,
// and report status.phase=Deleting, before the owned resources are
// garbage collected.
const finalizerName = "kubebird.github.io/finalizer"

// phaseProvisioning is the value Reconcile reports in status.phase while
// the StatefulSet or its databases aren't ready yet.
const phaseProvisioning = "Provisioning"

// phaseReady is the value Reconcile reports in status.phase once the
// StatefulSet pod is ready and every database in spec.databases has been
// created.
const phaseReady = "Ready"

// phaseDeleting is the value Reconcile reports in status.phase while an
// Instance's owned resources are being garbage collected.
const phaseDeleting = "Deleting"

// phaseUpgrading is the value Reconcile reports in status.phase while
// spec.version is being upgraded to a new Firebird major version (see
// reconcileMajorUpgrade), or rolled onto another release with sync replicas
// (see reconcileVersionRollout).
const phaseUpgrading = "Upgrading"

// phaseSeeding is status.phase while replicas are seeded from the primary
// (status.replication.seed): the primary restarts into the copy window and
// serves nothing until its server is ready again.
const phaseSeeding = "Seeding"

// waitRequeueInterval is how soon Reconcile runs again after a step that
// is waiting on the cluster (see waitingError) rather than failing.
const waitRequeueInterval = 5 * time.Second

// waitingError reports that a reconcile step can't go further until the
// cluster catches up (e.g. a pod stopping, or a backup Pod finishing),
// rather than that it failed: reconcileInstance's caller records it in
// status.message, not status.error, and requeues. reconcileDeletion
// returns it like any other error, as before.
type waitingError struct{ msg string }

func (e *waitingError) Error() string { return e.msg }

// waiting returns a waitingError with a fmt.Sprintf-formatted message.
func waiting(format string, args ...any) error {
	return &waitingError{msg: fmt.Sprintf(format, args...)}
}

// InstanceReconciler reconciles a Instance object
type InstanceReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// RestConfig and ClientSet are used to exec isql inside the Firebird
	// pod to provision databases; see reconcileDatabases.
	RestConfig *rest.Config
	ClientSet  kubernetes.Interface

	// newExecutor creates pod exec executors; nil means
	// remotecommand.NewSPDYExecutor. Replaced by tests.
	newExecutor executorFactory

	// seeds tracks the replica seed copies running in the background (see
	// startSeedRunIfNeeded), and seedEvents triggers a reconcile when one
	// returns; nil (outside a manager) means none is triggered.
	seeds      seedRuns
	seedEvents chan event.GenericEvent

	// ReplicationLogPollInterval is how often an Instance with replicas is
	// reconciled to read the primary's replication.log (see
	// reconcileReplicationLog); zero means
	// DefaultReplicationLogPollInterval.
	ReplicationLogPollInterval time.Duration

	// FenceImage is the fencing sidecar's image; empty means
	// fence.DefaultImage.
	FenceImage string
}

// +kubebuilder:rbac:groups=kubebird.github.io,namespace=kubebird-system,resources=instances,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kubebird.github.io,namespace=kubebird-system,resources=instances/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kubebird.github.io,namespace=kubebird-system,resources=instances/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,namespace=kubebird-system,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=persistentvolumeclaims,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=pods,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=pods/exec,verbs=create
// +kubebuilder:rbac:groups=batch,namespace=kubebird-system,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,namespace=kubebird-system,resources=leases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",namespace=kubebird-system,resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,namespace=kubebird-system,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete

// Reconcile drives the cluster state for an Instance towards the desired
// state: a Secret-backed StatefulSet running Firebird, a Service exposing
// it, and a ConfigMap of database aliases, then exec's isql inside the
// pod once it is ready to create the requested databases. The StatefulSet
// pod template carries an annotation hashing the Secret's current
// password (see mutateStatefulSet), so a password rotation naturally
// triggers a pod restart, picked up by the image's own entrypoint the
// same way a delete/recreate of the Instance already does.
func (r *InstanceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	instance := &kubebirdv1.Instance{}
	if err := r.Get(ctx, req.NamespacedName, instance); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get Instance: %w", err)
	}

	if err := r.reconcileNames(ctx, instance); err != nil {
		return ctrl.Result{}, err
	}
	if !instance.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.reconcileDeletion(ctx, instance)
	}

	if !controllerutil.ContainsFinalizer(instance, finalizerName) {
		controllerutil.AddFinalizer(instance, finalizerName)
		if err := r.Update(ctx, instance); err != nil {
			return ctrl.Result{}, fmt.Errorf("failed to add finalizer: %w", err)
		}
	}

	reconcileErr := r.reconcileInstance(ctx, instance)
	if wait := (*waitingError)(nil); errors.As(reconcileErr, &wait) {
		if err := r.setProgress(ctx, instance, wait.Error()); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: waitRequeueInterval}, nil
	}
	if err := r.setError(ctx, instance, reconcileErr); err != nil {
		return ctrl.Result{}, err
	}
	if reconcileErr != nil {
		return ctrl.Result{}, reconcileErr
	}
	return ctrl.Result{RequeueAfter: r.replicationLogPoll(instance)}, nil
}

// reconcileInstance drives the cluster state for a non-deleted Instance
// towards its desired state. Once the StatefulSet's pod is ready, it also
// reconciles a CronJob per enabled spec.backup.retention frequency
// (reconcileScheduledBackups) — Kubernetes' own CronJob controller drives
// each one's actual schedule from there, not Reconcile itself.
func (r *InstanceReconciler) reconcileInstance(ctx context.Context, instance *kubebirdv1.Instance) error {
	if err := r.reconcileSecrets(ctx, instance); err != nil {
		return err
	}

	// A promotion takes over until the primary role has moved: nothing
	// else may run against the old primary, held or gone, or the member
	// being promoted.
	if handled, err := r.reconcilePromotion(ctx, instance); handled || err != nil {
		return err
	}

	// Before any step that may fail or wait because the primary is down.
	if err := r.trackPrimaryReadiness(ctx, instance, time.Now()); err != nil {
		return err
	}

	// A major version upgrade takes over until its backups are taken and
	// the old storage is released; only then does the rest of this
	// function start spec.version on fresh storage, restoring them.
	if handled, err := r.reconcileMajorUpgrade(ctx, instance); handled || err != nil {
		return err
	}

	// Refused before anything is touched, like a downgrade: replication
	// the primary can't run must not reach its pod template.
	password, err := r.sysdbaPassword(ctx, instance)
	if err != nil {
		return err
	}
	if err := checkReplicationSupported(instance, password); err != nil {
		return err
	}
	if err := r.reconcileReplicationSecret(ctx, instance, password); err != nil {
		return err
	}

	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: aliasesConfigMapName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		return r.mutateAliasesConfigMap(cm, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile aliases ConfigMap: %w", err)
	}

	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: instance.Name, Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		return r.mutateService(svc, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile Service: %w", err)
	}

	if err := r.reconcilePrimaryDependencies(ctx, instance); err != nil {
		return err
	}

	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: primaryMemberName(instance), Namespace: instance.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		return r.mutateStatefulSet(ctx, sts, instance)
	}); err != nil {
		return fmt.Errorf("failed to reconcile StatefulSet: %w", err)
	}

	if err := r.releaseStaleSeedHold(ctx, instance); err != nil {
		return err
	}

	if sts.Status.ReadyReplicas > 0 {
		if err := r.reconcileUsers(ctx, instance); err != nil {
			return err
		}
	}

	if err := r.reconcileDatabases(ctx, instance, sts); err != nil {
		return err
	}
	if err := r.reconcilePublications(ctx, instance, sts); err != nil {
		return err
	}
	if err := r.reconcileReplicasWithPhase(ctx, instance, sts); err != nil {
		return err
	}

	if sts.Status.ReadyReplicas > 0 {
		if err := r.reconcileOnceServing(ctx, instance, sts); err != nil {
			return err
		}
	}

	if sts.Status.ReadyReplicas > 0 && len(instance.Status.Databases) >= len(instance.Spec.Databases) {
		if err := r.finishMajorUpgrade(ctx, instance); err != nil {
			return err
		}
		if err := r.setPhase(ctx, instance, readyPhase(instance)); err != nil {
			return err
		}
		if err := r.setAvailable(ctx, instance, metav1.ConditionTrue,
			"StatefulSetReady", "Firebird instance is ready"); err != nil {
			return err
		}
		return nil
	}
	phase := phaseProvisioning
	if instance.Status.Upgrade != nil {
		phase = phaseUpgrading
	}
	if err := r.setPhase(ctx, instance, phase); err != nil {
		return err
	}
	if primaryFailed(instance, time.Now()) {
		return r.setAvailable(ctx, instance, metav1.ConditionFalse, "PrimaryFailed",
			fmt.Sprintf("The primary %s has been not ready for longer than %s (spec.replication.failover.after)",
				primaryMemberName(instance), failoverAfter(instance)))
	}
	return r.setAvailable(ctx, instance, metav1.ConditionFalse,
		"StatefulSetNotReady", "Waiting for the Firebird StatefulSet to become ready")
}

// reconcileSecrets ensures SYSDBA's, the regular users' and the S3
// destinations' Secrets.
func (r *InstanceReconciler) reconcileSecrets(ctx context.Context, instance *kubebirdv1.Instance) error {
	if err := r.reconcileSysdbaSecret(ctx, instance); err != nil {
		return err
	}
	if err := r.reconcileRegularUserSecrets(ctx, instance); err != nil {
		return err
	}
	return r.reconcileS3Secrets(ctx, instance)
}

// reconcilePrimaryDependencies ensures what the primary's pod needs to
// start: its PVCs and, when it's fenced, the Lease its server only runs
// while holding (with what the replicas' sidecars need).
func (r *InstanceReconciler) reconcilePrimaryDependencies(ctx context.Context, instance *kubebirdv1.Instance) error {
	if err := r.reconcilePVCs(ctx, instance); err != nil {
		return err
	}
	return r.reconcileFencing(ctx, instance)
}

// reconcileOnceServing runs the steps that need the primary's pod ready:
// releasing the storage a move onto member names left (once the pod runs
// its current template, the promoted member's), the scheduled backup
// CronJobs, and the version label.
func (r *InstanceReconciler) reconcileOnceServing(ctx context.Context, instance *kubebirdv1.Instance, sts *appsv1.StatefulSet) error {
	if err := r.releaseLegacyStorage(ctx, instance, podTemplateRolledOut(sts)); err != nil {
		return err
	}
	if err := r.releaseFencing(ctx, instance, podTemplateRolledOut(sts)); err != nil {
		return err
	}
	if err := r.reconcileScheduledBackups(ctx, instance); err != nil {
		return err
	}
	return r.reconcileFirebirdVersion(ctx, instance)
}

// reconcileDeletion logs an Instance's deletion, reports status.phase as
// Deleting and status.message with the specific operation currently
// underway (see setDeletionMessage), backs up its databases when a backup
// destination exists (hasBackupDestination, i.e. spec.backup.enabled is
// true and spec.backup.destinations has a "local" or "s3" entry) and
// spec.backup.backupOnDelete is true (the default) — see backupDatabases —
// always releases the
// primary/shadow PVCs regardless of spec.backup (see
// releasePrimaryAndShadowStorage — without a backup volume that data is
// simply gone), and removes the finalizer so the API server can complete
// the deletion; the objects Kubebird created are removed by Kubernetes'
// garbage collection of their owner references. The backup volume itself,
// when it exists, is never touched here: backupDatabases always leaves it
// in place for a later Instance recreated under the same name to restore
// from.
func (r *InstanceReconciler) reconcileDeletion(ctx context.Context, instance *kubebirdv1.Instance) error {
	if !controllerutil.ContainsFinalizer(instance, finalizerName) {
		return nil
	}

	logf.FromContext(ctx).Info("Deleting Instance", "name", instance.Name)

	if err := r.setPhase(ctx, instance, phaseDeleting); err != nil {
		return fmt.Errorf("failed to report Deleting phase: %w", err)
	}
	if err := r.setDeletionMessage(ctx, instance, "Deleting Instance"); err != nil {
		return err
	}

	// Once a major version upgrade is past BackingUp, the backup volume
	// already holds the backup it took of the version it's upgrading
	// from, and the primary storage holds nothing (yet) worth backing up
	// over it: until the upgrade finishes, it's at most partly restored.
	upgrade := instance.Status.Upgrade
	backedUp := upgrade != nil && upgrade.Stage != kubebirdv1.UpgradeStageBackingUp
	if hasBackupDestination(instance) && backupOnDelete(instance) && !backedUp {
		version := instance.Spec.Version
		if upgrade != nil {
			// Still BackingUp: the databases are the old version's.
			version = upgrade.FromVersion
		}
		if err := r.backupDatabases(ctx, instance, version); err != nil {
			return err
		}
	}

	if err := r.releasePrimaryAndShadowStorage(ctx, instance); err != nil {
		return err
	}
	// Left by a move onto member names whose new primary never became
	// ready.
	if err := r.releaseLegacyStorage(ctx, instance, true); err != nil {
		return err
	}
	// The replica members' PVCs, never owner-referenced, hold copies of
	// the primary's databases only.
	if err := r.removeStaleMembers(ctx, instance, nil); err != nil {
		return err
	}
	if err := r.releaseReplicationStorage(ctx, instance); err != nil {
		return err
	}

	if err := r.setDeletionMessage(ctx, instance, "Removing finalizer"); err != nil {
		return err
	}
	controllerutil.RemoveFinalizer(instance, finalizerName)
	if err := r.Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to remove finalizer: %w", err)
	}
	return nil
}

// setProgress records message, describing what Reconcile is waiting on
// (see waitingError), in status.message and clears status.error, skipping
// the write when nothing changed.
func (r *InstanceReconciler) setProgress(ctx context.Context, instance *kubebirdv1.Instance, message string) error {
	if instance.Status.Message == message && instance.Status.Error == "" {
		return nil
	}
	instance.Status.Message = message
	instance.Status.Error = ""
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to report progress: %w", err)
	}
	return nil
}

// setDeletionMessage records the operation reconcileDeletion is currently
// performing in status.message, so `kubectl get instances` reflects
// deletion progress (e.g. while backupDatabases waits on the pod)
// instead of showing a stale pre-deletion message. Skips the write when
// the message hasn't changed. Unlike setError, this never touches
// status.error: deletion isn't a reconcile failure.
func (r *InstanceReconciler) setDeletionMessage(ctx context.Context, instance *kubebirdv1.Instance, message string) error {
	if instance.Status.Message == message {
		return nil
	}
	instance.Status.Message = message
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to report deletion progress: %w", err)
	}
	return nil
}

// backupDatabases runs a final backup of every database recorded in
// instance.Status.Databases, plus the instance's security database (see
// backupDatabasesOffline), into the backup volume, or streamed into the
// S3 bucket without one (see streamingBaseBackupScript). Only called
// when a backup destination exists (hasBackupDestination) and
// spec.backup.backupOnDelete is true — releasePrimaryAndShadowStorage deletes the primary/shadow PVCs
// regardless, so without a backup volume, or with backupOnDelete set to
// false, that data is simply lost.
//
// Every one of those backups runs the same way: gbak can't back up a
// database that a live server still has open (confirmed against the
// actual image: "Database already opened with engine instance,
// incompatible with current" over a local connection, and
// remote/service-manager access is refused outright regardless, at least
// for the security database) — so this scales the StatefulSet to 0
// replicas first, stopping the pod and releasing every database's live
// engine instance, then runs local gbak backups from a short-lived helper
// Pod that mounts the same PVCs instead (see backupDatabasesOffline).
// Unlike instance.Status.Databases, the security database always exists
// by this point regardless of spec.databases — the security-database-init
// initContainer seeds one even for an Instance with none — so this always
// backs it up too, rather than only when instance.Status.Databases is
// non-empty.
//
// Each stage is driven by observable cluster state rather than a status
// field, so it's naturally idempotent across the repeated reconciles this
// needs (StatefulSet scale-down and pod termination both take real time):
// spec.Replicas still non-zero means the pod hasn't been asked to stop
// yet; spec.Replicas zero but status.Replicas still non-zero means it
// hasn't fully stopped yet; both zero means it's safe to back up.
//
// version is the Firebird version that wrote the databases: spec.version,
// except while a major version upgrade backs up the version it's
// upgrading from (see reconcileMajorUpgrade), which also calls this.
func (r *InstanceReconciler) backupDatabases(ctx context.Context, instance *kubebirdv1.Instance, version string) error {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{Name: primaryMemberName(instance), Namespace: instance.Namespace}, sts)
	switch {
	case apierrors.IsNotFound(err):
		logf.FromContext(ctx).Info("Skipping final backup: StatefulSet no longer exists", "name", instance.Name)
		return nil
	case err != nil:
		return fmt.Errorf("failed to get StatefulSet: %w", err)
	case sts.Spec.Replicas == nil || *sts.Spec.Replicas != 0:
		if err := r.setDeletionMessage(ctx, instance, "Stopping the Firebird pod to back up its databases"); err != nil {
			return err
		}
		zero := int32(0)
		sts.Spec.Replicas = &zero
		if err := r.Update(ctx, sts); err != nil {
			return fmt.Errorf("failed to stop the Firebird pod: %w", err)
		}
		return waiting("stopping the Firebird pod before backing up its databases")
	case sts.Status.Replicas != 0:
		if err := r.setDeletionMessage(ctx, instance, "Stopping the Firebird pod to back up its databases"); err != nil {
			return err
		}
		return waiting("waiting for the Firebird pod to stop before backing up its databases")
	default:
		if err := r.setDeletionMessage(ctx, instance, "Backing up databases into the backup volume"); err != nil {
			return err
		}
		if err := r.backupDatabasesOffline(ctx, instance, version); err != nil {
			return err
		}
	}
	return nil
}

// releasePrimaryAndShadowStorage deletes the primary and (if configured)
// shadow PVCs on every Instance deletion — regardless of spec.backup —
// but never the backup PVC itself: when a backup volume exists and
// spec.backup.backupOnDelete is true, backupDatabases has already
// preserved this data there, and it's always left in place for a later
// Instance recreated under the same name to restore from; without a
// backup volume, or with backupOnDelete set to false, the data is simply
// gone.
func (r *InstanceReconciler) releasePrimaryAndShadowStorage(ctx context.Context, instance *kubebirdv1.Instance) error {
	if err := r.setDeletionMessage(ctx, instance, "Releasing primary and shadow storage"); err != nil {
		return err
	}
	if err := r.deletePVC(ctx, instance, primaryPVCName(instance)); err != nil {
		return err
	}
	if instance.Spec.Storage.Shadow != nil {
		if err := r.deletePVC(ctx, instance, shadowPVCName(instance)); err != nil {
			return err
		}
	}
	return nil
}

// setError records the message from the most recent reconcile failure in
// status.error, clearing it once Reconcile succeeds again, and mirrors a
// human-readable summary into status.message: the error itself when set,
// otherwise status.warning when reconcileDatabases has set one (see
// orphanedBackups), otherwise the Available condition's message. It skips
// the status write when nothing changed.
func (r *InstanceReconciler) setError(ctx context.Context, instance *kubebirdv1.Instance, reconcileErr error) error {
	message := ""
	if reconcileErr != nil {
		message = reconcileErr.Error()
	}

	summary := message
	if summary == "" {
		summary = instance.Status.Warning
	}
	if summary == "" {
		if cond := apimeta.FindStatusCondition(instance.Status.Conditions, conditionTypeAvailable); cond != nil {
			summary = cond.Message
		}
	}

	if instance.Status.Error == message && instance.Status.Message == summary {
		return nil
	}
	instance.Status.Error = message
	instance.Status.Message = summary
	return r.Status().Update(ctx, instance)
}

// reconcileReplicasWithPhase runs reconcileReplicas, reporting the Seeding
// phase while a seed runs, and Upgrading while a rollout with sync replicas
// does: reconcileReplicas waits throughout either, so reconcileInstance
// never reaches its own phase update meanwhile.
func (r *InstanceReconciler) reconcileReplicasWithPhase(ctx context.Context, instance *kubebirdv1.Instance, sts *appsv1.StatefulSet) error {
	err := r.reconcileReplicas(ctx, instance, sts)
	if phase := readyPhase(instance); phase != phaseReady {
		if perr := r.setPhase(ctx, instance, phase); perr != nil {
			return perr
		}
	}
	return err
}

// readyPhase is the phase of an Instance whose pod is ready with every
// database created: Seeding while a seed runs, Upgrading while a rollout
// with sync replicas does, else Ready.
func readyPhase(instance *kubebirdv1.Instance) string {
	switch {
	case replicaSeedInProgress(instance):
		return phaseSeeding
	case replicaRollout(instance) != nil:
		return phaseUpgrading
	}
	return phaseReady
}

// setPhase records instance's high-level lifecycle phase, skipping the
// status write when nothing changed.
func (r *InstanceReconciler) setPhase(ctx context.Context, instance *kubebirdv1.Instance, phase string) error {
	if instance.Status.Phase == phase {
		return nil
	}
	instance.Status.Phase = phase
	return r.Status().Update(ctx, instance)
}

// setAvailable records the Available condition on instance, skipping the
// status write when nothing changed.
func (r *InstanceReconciler) setAvailable(ctx context.Context, instance *kubebirdv1.Instance, status metav1.ConditionStatus, reason, message string) error {
	changed := apimeta.SetStatusCondition(&instance.Status.Conditions, metav1.Condition{
		Type:               conditionTypeAvailable,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: instance.Generation,
	})
	if !changed {
		return nil
	}
	return r.Status().Update(ctx, instance)
}

// instanceSecretRefs indexes an Instance under secretRefIndexField by the
// Secrets it references (see findInstancesForSecret).
func instanceSecretRefs(obj client.Object) []string {
	instance, ok := obj.(*kubebirdv1.Instance)
	if !ok {
		return nil
	}
	return append(userSecretNames(instance), s3SecretNames(instance)...)
}

// findInstancesForSecret maps a Secret to the Instances that reference it
// as the credentials of SYSDBA or of a regular user, or from their s3
// backup destination, so Reconcile runs as soon as the Secret appears or
// changes instead of waiting for a poll.
func (r *InstanceReconciler) findInstancesForSecret(ctx context.Context, secret client.Object) []reconcile.Request {
	var list kubebirdv1.InstanceList
	if err := r.List(ctx, &list,
		client.InNamespace(secret.GetNamespace()),
		client.MatchingFields{secretRefIndexField: secret.GetName()},
	); err != nil {
		logf.FromContext(ctx).Error(err, "Failed to list Instances for Secret", "secret", secret.GetName())
		return nil
	}

	requests := make([]reconcile.Request, 0, len(list.Items))
	for _, item := range list.Items {
		requests = append(requests, reconcile.Request{
			NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
		})
	}
	return requests
}

// findInstanceForPod maps an Instance's Firebird or replica pod to the
// Instance, so a replica seed moves on as soon as a pod it waits for gets
// there (e.g. into its replica-seed init container): neither the pod's
// StatefulSet status nor anything else changes then. Other pods carrying
// the instance label (backup Jobs, the delete-time backup Pod) are ignored.
func findInstanceForPod(_ context.Context, pod client.Object) []reconcile.Request {
	labels := pod.GetLabels()
	name := labels[instanceLabelKey]
	component := labels[firebirdComponentLabelKey]
	if name == "" || (component != firebirdComponentValue && component != replicaComponentValue) {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: name, Namespace: pod.GetNamespace()}}}
}

// SetupWithManager sets up the controller with the Manager.
func (r *InstanceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &kubebirdv1.Instance{}, secretRefIndexField,
		instanceSecretRefs); err != nil {
		return fmt.Errorf("failed to index Instance by user secretRef: %w", err)
	}

	r.seedEvents = make(chan event.GenericEvent, replicaSeedEventBuffer)
	return ctrl.NewControllerManagedBy(mgr).
		For(&kubebirdv1.Instance{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&batchv1.CronJob{}).
		Owns(&corev1.Secret{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&rbacv1.Role{}).
		Owns(&rbacv1.RoleBinding{}).
		Owns(&coordinationv1.Lease{}, builder.WithPredicates(leaseHolderChanged())).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(r.findInstancesForSecret)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(findInstanceForPod)).
		WatchesRawSource(source.Channel(r.seedEvents, &handler.EnqueueRequestForObject{})).
		Named("instance").
		Complete(r)
}
