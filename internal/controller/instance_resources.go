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
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"maps"
	"path"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// generatedPasswordLength is the number of random bytes used to generate a
// SYSDBA password; base64-encoded this yields a 32-character string.
const generatedPasswordLength = 24

// Layout and naming conventions for resources managed on behalf of an
// Instance, following the firebirdsql/firebird image's documented
// environment variables and data volume layout.
const (
	firebirdPort            = 3050
	primaryDataMountPath    = "/var/lib/firebird/data"
	shadowDataMountPath     = "/var/lib/firebird/shadow"
	backupDataMountPath     = "/var/lib/firebird/backup"
	sysdbaSecretUsernameKey = "username"
	sysdbaSecretPasswordKey = "password"
	sysdbaUsername          = "SYSDBA"

	aliasesConfigMapKey  = "databases.conf"
	aliasesMountPath     = "/opt/firebird/databases.conf"
	aliasesMountFileName = "databases.conf"

	primaryVolumeName = "primary"
	shadowVolumeName  = "shadow"
	backupVolumeName  = "backup"
	aliasesVolumeName = "aliases"

	containerName = "firebird"
	// securityDatabaseEnvName points the engine at the security database's
	// relocated path (securityDatabasePath), an override the image documents.
	securityDatabaseEnvName           = "FIREBIRD_CONF_SecurityDatabase"
	securityDatabaseInitContainerName = "security-database-init"

	// instanceLabelKey labels every object Kubebird creates on behalf of
	// an Instance, so `kubectl get all,pvc,secrets,configmaps
	// -l kubebird.github.io/instance=<name>` finds all of them.
	instanceLabelKey = "kubebird.github.io/instance"

	// sysdbaPasswordAnnotationKey records a hash of the SYSDBA Secret's
	// current password on the StatefulSet's pod template (see
	// mutateStatefulSet), so that rotating the Secret changes the
	// template and lets the StatefulSet controller's own rolling update
	// restart the pod - the same path a brand-new pod already takes to
	// pick up FIREBIRD_ROOT_PASSWORD, rather than Kubebird pushing the
	// change to the live server itself.
	sysdbaPasswordAnnotationKey = "kubebird.github.io/sysdba-password-hash"

	// firebirdComponentLabelKey/firebirdComponentValue scope the
	// StatefulSet's own Selector/pod template to just the Firebird server
	// Pod itself, via firebirdPodSelector below. Every other Pod Kubebird
	// creates for an Instance - the scheduled backup CronJob's Job pods
	// (instance_backup_schedule.go) and the delete-time gbak backup Pod
	// (createDatabaseBackupPod) - is labelled with plain labelsForInstance
	// and so is deliberately left out: neither listens on firebirdPort, and
	// a Service selector of labelsForInstance alone (as it used to be)
	// would match them too, adding them as broken Endpoints. The Services
	// select on roleLabelKey instead, which those Pods don't carry either.
	firebirdComponentLabelKey = "app.kubernetes.io/component"
	firebirdComponentValue    = "firebird"

	// roleLabelKey is a Firebird server pod's role, rolePrimary or
	// roleReplica, which the "<name>" and "<name>-ro" Services select on
	// (primaryServiceSelector, replicaServiceSelector), so a promotion
	// moves clients by moving the label. It's part of the pod templates,
	// not patched onto the pods: a recreated pod gets it from its
	// StatefulSet, so the Services reach it with the operator down. It
	// stays out of the StatefulSets' selectors, which are immutable.
	roleLabelKey = "kubebird.github.io/role"
	rolePrimary  = "primary"
	roleReplica  = "replica"

	// memberLabelKey names the member a pod belongs to, in its
	// StatefulSet's selector, so each member's StatefulSet selects its own
	// pod alone. A legacy instance's "<name>" StatefulSet, created before
	// it, has none, and its selector is immutable.
	memberLabelKey = "kubebird.github.io/member"
)

func labelsForInstance(name string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       "firebird",
		"app.kubernetes.io/instance":   name,
		"app.kubernetes.io/managed-by": "kubebird-controller",
		instanceLabelKey:               name,
	}
}

// firebirdPodSelector returns labelsForInstance(name) plus the component
// label that identifies the primary's Firebird server Pod - used for the
// StatefulSet's own Selector/pod template and the scheduled backups' pod
// affinity. See firebirdComponentLabelKey.
func firebirdPodSelector(name string) map[string]string {
	labels := labelsForInstance(name)
	labels[firebirdComponentLabelKey] = firebirdComponentValue
	return labels
}

// withRole returns a copy of labels with roleLabelKey set to role.
func withRole(labels map[string]string, role string) map[string]string {
	out := maps.Clone(labels)
	out[roleLabelKey] = role
	return out
}

// primaryServiceSelector selects the pod holding the primary role, for the
// "<name>" Service. Backup Job and Pod pods carry the instance label but
// no role, so they never match.
func primaryServiceSelector(name string) map[string]string {
	return withRole(labelsForInstance(name), rolePrimary)
}

// replicaServiceSelector selects the pods holding the replica role, for
// the "<name>-ro" Service.
func replicaServiceSelector(name string) map[string]string {
	return withRole(labelsForInstance(name), roleReplica)
}

// sysdbaSecretRefName returns the Secret name backing
// spec.authentication.sysdba, defaulting to "<instance-name>-user-sysdba" when
// spec.authentication.sysdba.secretRef isn't specified.
func sysdbaSecretRefName(instance *kubebirdv1.Instance) string {
	return userSecretName(instance, kubebirdv1.SysdbaUserName)
}

// aliasesConfigMapName returns the name of the ConfigMap registering
// database aliases for the instance.
func aliasesConfigMapName(instance *kubebirdv1.Instance) string {
	return instance.Name + "-aliases"
}

// backupPVCName returns the name of the PVC staging backups for the
// instance.
func backupPVCName(instance *kubebirdv1.Instance) string {
	return instance.Name + "-" + backupVolumeName
}

// backupVolumeSpec returns the storage configuration for the instance's
// backup PVC, when spec.backup.enabled is true and spec.backup.destinations
// includes a "local" entry (the only currently implemented destination),
// or nil otherwise. The CRD's own validation only guarantees
// spec.backup.destinations is non-empty when enabled is true, not that one
// of its entries is "local" — a future non-local-only backup.destinations
// would leave this nil despite enabled being true. The first local entry
// found is used.
func backupVolumeSpec(instance *kubebirdv1.Instance) *kubebirdv1.StorageVolumeSpec {
	if !instance.Spec.Backup.Enabled {
		return nil
	}
	for _, t := range instance.Spec.Backup.Destinations {
		if t.Local != nil {
			return &t.Local.Storage
		}
	}
	return nil
}

// backupOnDelete reports whether deleting the instance should run one last
// backup into the backup volume, from spec.backup.backupOnDelete. Unset
// defaults to true, matching the CRD's own default.
func backupOnDelete(instance *kubebirdv1.Instance) bool {
	return instance.Spec.Backup.BackupOnDelete == nil || *instance.Spec.Backup.BackupOnDelete
}

// reconcilePVCs ensures the PVCs backing instance.Spec.Storage exist,
// creating any that are missing.
func (r *InstanceReconciler) reconcilePVCs(ctx context.Context, instance *kubebirdv1.Instance) error {
	primary := primaryMemberName(instance)
	if err := r.reconcileMemberPVC(ctx, instance, primary, primaryPVCName(instance), instance.Spec.Storage.Primary); err != nil {
		return fmt.Errorf("failed to reconcile primary PVC: %w", err)
	}
	if vol := backupVolumeSpec(instance); vol != nil {
		if err := r.reconcilePVC(ctx, instance, backupPVCName(instance), *vol); err != nil {
			return fmt.Errorf("failed to reconcile backup PVC: %w", err)
		}
	}
	if instance.Spec.Storage.Shadow != nil {
		if err := r.reconcileMemberPVC(ctx, instance, primary, shadowPVCName(instance), *instance.Spec.Storage.Shadow); err != nil {
			return fmt.Errorf("failed to reconcile shadow PVC: %w", err)
		}
	}
	return r.reconcileReplicationPVC(ctx, instance)
}

// reconcileMemberPVC is reconcilePVC for one of member's PVCs, labelled
// with the member (memberLabelKey) so removeStaleMembers finds it, except a
// legacy member's, whose PVCs predate the label.
func (r *InstanceReconciler) reconcileMemberPVC(ctx context.Context, instance *kubebirdv1.Instance, member, name string,
	vol kubebirdv1.StorageVolumeSpec) error {
	labels := labelsForInstance(instance.Name)
	if !legacyMember(instance, member) {
		labels[memberLabelKey] = member
	}
	return r.createPVCIfMissing(ctx, instance, name, vol, corev1.ReadWriteOnce, labels)
}

// reconcilePVC ensures a single PVC exists, creating it from vol when it
// doesn't. Like a StatefulSet's own volumeClaimTemplates, size and
// storage class are only applied at creation time: an existing PVC is
// left untouched, apart from its firebirdVersionLabelKey label, which
// syncFirebirdVersionLabel keeps in step with status.firebirdVersion. Unlike a StatefulSet's own PVCs, it isn't
// owner-referenced to the Instance, so it isn't garbage collected along
// with it — but only the backup PVC actually survives an Instance
// deletion this way: the primary and shadow PVCs are explicitly deleted
// by releasePrimaryAndShadowStorage regardless (see reconcileDeletion).
func (r *InstanceReconciler) reconcilePVC(ctx context.Context, instance *kubebirdv1.Instance, name string, vol kubebirdv1.StorageVolumeSpec) error {
	return r.reconcilePVCWithAccessMode(ctx, instance, name, vol, corev1.ReadWriteOnce)
}

// reconcilePVCWithAccessMode is reconcilePVC with the access mode a new
// PVC requests: ReadWriteMany for the async mode's replication PVC.
func (r *InstanceReconciler) reconcilePVCWithAccessMode(ctx context.Context, instance *kubebirdv1.Instance, name string,
	vol kubebirdv1.StorageVolumeSpec, accessMode corev1.PersistentVolumeAccessMode) error {
	return r.createPVCIfMissing(ctx, instance, name, vol, accessMode, labelsForInstance(instance.Name))
}

// createPVCIfMissing is reconcilePVCWithAccessMode with the labels a new
// PVC gets (plus the version label).
func (r *InstanceReconciler) createPVCIfMissing(ctx context.Context, instance *kubebirdv1.Instance, name string,
	vol kubebirdv1.StorageVolumeSpec, accessMode corev1.PersistentVolumeAccessMode, labels map[string]string) error {
	nsName := types.NamespacedName{Name: name, Namespace: instance.Namespace}
	existing := &corev1.PersistentVolumeClaim{}
	if err := r.Get(ctx, nsName, existing); err == nil {
		if err := r.syncFirebirdVersionLabel(ctx, instance, existing); err != nil {
			return fmt.Errorf("failed to label PVC %q with the Firebird version: %w", name, err)
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get PVC %q: %w", name, err)
	}

	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: instance.Namespace,
			Labels:    withFirebirdVersionLabel(instance, labels),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{accessMode},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: vol.Size},
			},
		},
	}
	if vol.Class != "" {
		pvc.Spec.StorageClassName = &vol.Class
	}

	if err := r.Create(ctx, pvc); err != nil {
		return fmt.Errorf("failed to create PVC %q: %w", name, err)
	}
	logf.FromContext(ctx).Info("Created PVC", "name", name)
	return nil
}

// deletePVC deletes the PVC named name, ignoring an already-missing one.
// Used by releasePrimaryAndShadowStorage to release the primary/shadow
// PVCs on every Instance deletion, regardless of whether a backup volume
// holds a final backup of their databases.
func (r *InstanceReconciler) deletePVC(ctx context.Context, instance *kubebirdv1.Instance, name string) error {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: instance.Namespace}}
	if err := r.Delete(ctx, pvc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to delete PVC %q: %w", name, err)
	}
	logf.FromContext(ctx).Info("Deleted PVC", "name", name)
	return nil
}

// reconcileSysdbaSecret ensures the Secret backing spec.authentication.sysdba
// exists (see reconcileUserSecret), its username key being SYSDBA.
func (r *InstanceReconciler) reconcileSysdbaSecret(ctx context.Context, instance *kubebirdv1.Instance) error {
	return r.reconcileUserSecret(ctx, instance, kubebirdv1.SysdbaUserName, sysdbaUsername)
}

// reconcileUserSecret ensures the Secret backing spec.authentication[user]
// exists. When its secretRef is set, that Secret must already exist (it's
// the user's responsibility to have created it) and reconciliation fails
// if it doesn't; when unset, the default Secret (see userSecretName) is
// created with username as its username key and a freshly generated random
// password if missing — except SYSDBA's, which, when the legacy
// "<instance-name>-sysdba" Secret of Kubebird 0.4.0 and earlier exists
// (see legacySysdbaSecretName), is created as a copy of it instead, keeping
// SYSDBA's password across the operator upgrade; the legacy Secret itself
// is left alone. An existing Secret, whether created by a previous
// reconcile or supplied by the user ahead of time, is left untouched, apart
// from its firebirdVersionLabelKey label (see syncFirebirdVersionLabel). The
// Secret is deliberately never owner-referenced to the Instance, so it
// survives deleting the Instance rather than being garbage collected along
// with it.
func (r *InstanceReconciler) reconcileUserSecret(ctx context.Context, instance *kubebirdv1.Instance, user, username string) error {
	secretRef := userSecretName(instance, user)
	nsName := types.NamespacedName{Name: secretRef, Namespace: instance.Namespace}

	existing := &corev1.Secret{}
	if err := r.Get(ctx, nsName, existing); err == nil {
		if err := r.syncFirebirdVersionLabel(ctx, instance, existing); err != nil {
			return fmt.Errorf("failed to label Secret %q of user %s with the Firebird version: %w", secretRef, user, err)
		}
		return nil
	} else if !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get Secret %q of user %s: %w", secretRef, user, err)
	}

	if instance.Spec.Authentication[user].SecretRef != "" {
		return fmt.Errorf("secret %q specified in spec.authentication.%s.secretRef not found", secretRef, user)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretRef,
			Namespace: instance.Namespace,
			Labels:    withFirebirdVersionLabel(instance, labelsForInstance(instance.Name)),
		},
	}

	legacy, err := r.legacySysdbaSecret(ctx, instance, user)
	if err != nil {
		return err
	}
	if legacy != nil {
		secret.Data = map[string][]byte{
			sysdbaSecretUsernameKey: []byte(username),
			sysdbaSecretPasswordKey: legacy.Data[sysdbaSecretPasswordKey],
		}
		if err := r.Create(ctx, secret); err != nil {
			return fmt.Errorf("failed to create Secret %q of user %s: %w", secretRef, user, err)
		}
		logf.FromContext(ctx).Info("Created user Secret from the legacy SYSDBA Secret",
			"name", secretRef, "legacy", legacy.Name, "user", user)
		return nil
	}

	password, err := generateRandomPassword()
	if err != nil {
		return fmt.Errorf("failed to generate password for user %s: %w", user, err)
	}
	secret.StringData = map[string]string{
		sysdbaSecretUsernameKey: username,
		sysdbaSecretPasswordKey: password,
	}

	if err := r.Create(ctx, secret); err != nil {
		return fmt.Errorf("failed to create Secret %q of user %s: %w", secretRef, user, err)
	}
	logf.FromContext(ctx).Info("Created user Secret with a generated password", "name", secretRef, "user", user)
	return nil
}

// legacySysdbaSecret returns the legacy "<instance-name>-sysdba" Secret
// (see legacySysdbaSecretName) when user is SYSDBA and that Secret exists
// with a password, or nil otherwise.
func (r *InstanceReconciler) legacySysdbaSecret(ctx context.Context, instance *kubebirdv1.Instance, user string) (*corev1.Secret, error) {
	if user != kubebirdv1.SysdbaUserName {
		return nil, nil
	}
	name := legacySysdbaSecretName(instance)
	legacy := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: instance.Namespace}, legacy); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get legacy SYSDBA Secret %q: %w", name, err)
	}
	if len(legacy.Data[sysdbaSecretPasswordKey]) == 0 {
		return nil, nil
	}
	return legacy, nil
}

// generateRandomPassword returns a cryptographically random, URL-safe
// base64-encoded string suitable for use as the SYSDBA password. The
// result never starts with '-': tools invoked with it as a bare
// "-password <value>" CLI argument (e.g. isql, in both Kubebird itself
// and its e2e tests) would otherwise misparse a leading '-' as a flag of
// its own rather than the password value.
func generateRandomPassword() (string, error) {
	for {
		buf := make([]byte, generatedPasswordLength)
		if _, err := rand.Read(buf); err != nil {
			return "", err
		}
		password := base64.RawURLEncoding.EncodeToString(buf)
		if password[0] != '-' {
			return password, nil
		}
	}
}

// mutateAliasesConfigMap populates a ConfigMap with a Firebird
// databases.conf file registering one alias per database in
// instance.Spec.Databases, so clients can connect using the alias
// instead of the in-pod filesystem path. Uses db.Alias if set, otherwise
// falls back to the database's own name. It also registers a security.db
// alias for the instance's security database, since mounting this file
// over the image's own databases.conf (see aliasesMountPath) would
// otherwise drop the image's default one; RemoteAccess is disabled on it
// so it's only reachable through the embedded/local connection Kubebird
// itself uses at boot to apply FIREBIRD_ROOT_PASSWORD. The alias points
// at the security database's actual location on the primary PVC
// (securityDatabasePath) rather than the image's built-in $(dir_secDb)
// macro, matching the FIREBIRD_CONF_SecurityDatabase override set on the
// firebird container in mutateStatefulSet — $(dir_secDb) is a fixed macro
// tied to the image's install root and doesn't follow that override.
func (r *InstanceReconciler) mutateAliasesConfigMap(cm *corev1.ConfigMap, instance *kubebirdv1.Instance) error {
	cm.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	cm.Data = map[string]string{aliasesConfigMapKey: aliasesConfig(instance, false)}
	return controllerutil.SetControllerReference(instance, cm, r.Scheme)
}

// aliasesConfig renders databases.conf: one alias per spec.databases entry,
// plus the security.db alias, reachable remotely only when
// securityRemoteAccess is true (a replica's, which the primary's
// sync_replica connects to remotely).
func aliasesConfig(instance *kubebirdv1.Instance, securityRemoteAccess bool) string {
	var b strings.Builder
	for _, db := range instance.Spec.Databases {
		alias := db.Name
		if db.Alias != nil && *db.Alias != "" {
			alias = *db.Alias
		}
		fmt.Fprintf(&b, "%s = %s\n", alias, path.Join(primaryDataMountPath, db.Name))
	}
	fmt.Fprintf(&b, "security.db = %s\n{\n\tRemoteAccess = %t\n\tDefaultDbCachePages = 50\n}\n",
		securityDatabasePath(instance), securityRemoteAccess)
	return b.String()
}

// mutateService applies the desired spec to a Service exposing the
// instance. Only mutable fields are touched so that immutable ones
// (e.g. clusterIP) assigned by the API server are preserved on update.
func (r *InstanceReconciler) mutateService(svc *corev1.Service, instance *kubebirdv1.Instance) error {
	svcType := instance.Spec.Service.Type
	if svcType == "" {
		svcType = corev1.ServiceTypeClusterIP
	}
	port := instance.Spec.Service.Port
	if port == 0 {
		port = firebirdPort
	}

	svc.Labels = withFirebirdVersionLabel(instance, labelsForInstance(instance.Name))
	svc.Spec.Type = svcType
	svc.Spec.Selector = primaryServiceSelector(instance.Name)
	svc.Spec.Ports = []corev1.ServicePort{
		{
			Name:       containerName,
			Protocol:   corev1.ProtocolTCP,
			Port:       port,
			TargetPort: intstr.FromInt32(firebirdPort),
		},
	}

	return controllerutil.SetControllerReference(instance, svc, r.Scheme)
}

// mutateStatefulSet applies the desired spec to the StatefulSet running
// the Firebird server. The selector is immutable after creation, so it's
// only set the first time. The pod template is built from the firebird
// container, the security-database-init initContainer and the volumes,
// then each feature adds its own part: the S3 restore, replication, async
// replication and a replica seed's hold.
func (r *InstanceReconciler) mutateStatefulSet(ctx context.Context, sts *appsv1.StatefulSet, instance *kubebirdv1.Instance) error {
	labels := memberSelector(instance, sts.Name)
	replicas := int32(1)

	if sts.CreationTimestamp.IsZero() {
		sts.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		// Immutable: a member's is role-neutral (see membersServiceName),
		// a legacy instance's "<name>" StatefulSet keeps the "<name>"
		// Service.
		sts.Spec.ServiceName = instance.Name
		if !legacyMember(instance, sts.Name) {
			sts.Spec.ServiceName = membersServiceName(instance)
		}
	}

	password, err := r.sysdbaPassword(ctx, instance)
	if err != nil {
		return err
	}
	version, err := r.primaryFirebirdVersionFor(ctx, instance, sts)
	if err != nil {
		return err
	}
	image := firebirdImage(instance, version)

	sts.Labels = withFirebirdVersionLabel(instance, labels)
	sts.Spec.Replicas = &replicas
	if sts.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		// A replica member promoted to primary has OnDelete (see
		// mutateReplicaStatefulSet); the primary's pod restarts on its
		// template changing.
		sts.Spec.UpdateStrategy = appsv1.StatefulSetUpdateStrategy{Type: appsv1.RollingUpdateStatefulSetStrategyType}
	}
	template := &sts.Spec.Template
	template.Labels = memberPodLabels(instance, sts.Name, rolePrimary)
	// Forces a rolling recreate of the pod whenever the SYSDBA Secret's
	// password changes: FIREBIRD_ROOT_PASSWORD (see firebirdContainer) is
	// only resolved and applied by the image's entrypoint at container
	// start, so nothing short of a restart picks up a rotated password.
	// Kubebird doesn't need to detect or push the change itself - it just
	// has to make sure the template actually changes, which this
	// annotation guarantees regardless of what else did or didn't change
	// this reconcile.
	template.Annotations = map[string]string{sysdbaPasswordAnnotationKey: sha256Hex(password)}
	template.Spec.Containers = []corev1.Container{firebirdContainer(instance, image)}
	template.Spec.InitContainers = []corev1.Container{securityDatabaseInitContainer(instance, image)}
	template.Spec.Volumes = podVolumes(instance)
	addS3RestoreToPodTemplate(sts, instance)
	addReplicationToPodTemplate(sts, instance, password)
	addAsyncReplicationToPodTemplate(sts, instance)
	addReplicaSeedToPodTemplate(sts, instance, image)
	// Last: the sidecar goes before every other init container.
	addFencingToPodTemplate(sts, instance, r.fenceImage())
	addSpillDrainToPodTemplate(sts, instance)
	// Copied as is: changing spec.affinity changes the pod template, so the
	// pod is rescheduled under the new rules.
	template.Spec.Affinity = instance.Spec.Affinity.DeepCopy()
	return controllerutil.SetControllerReference(instance, sts, r.Scheme)
}

// firebirdSecurityContext is the security context of every container
// running the Firebird image. firebirdsql/firebird's entrypoint needs
// root's full DAC override (e.g. to remove /opt/firebird/SYSDBA.password,
// and to write into /tmp/firebird, both owned by the image's own
// "firebird" user) whenever FIREBIRD_ROOT_PASSWORD is set, which Kubebird
// always does. So RunAsNonRoot is left unset and Capabilities aren't
// dropped; this satisfies the "baseline" Pod Security Standard, not
// "restricted".
func firebirdSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
}

// firebirdContainer returns the container running the Firebird server on
// image.
func firebirdContainer(instance *kubebirdv1.Instance, image string) corev1.Container {
	return corev1.Container{
		Name:            containerName,
		Image:           image,
		SecurityContext: firebirdSecurityContext(),
		Ports: []corev1.ContainerPort{
			{Name: containerName, ContainerPort: firebirdPort},
		},
		Env: []corev1.EnvVar{
			{
				Name: "FIREBIRD_ROOT_PASSWORD",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: sysdbaSecretRefName(instance)},
						Key:                  sysdbaSecretPasswordKey,
					},
				},
			},
			// Points the engine's own security database at its persistent
			// location on the primary PVC (see securityDatabasePath)
			// instead of the image's default under /opt/firebird, which the
			// security-database-init initContainer has already populated
			// by the time this container starts.
			{Name: securityDatabaseEnvName, Value: securityDatabasePath(instance)},
		},
		VolumeMounts:   volumeMounts(instance),
		LivenessProbe:  firebirdLivenessProbe(),
		ReadinessProbe: primaryReadinessProbe(),
	}
}

// securityDatabaseInitContainer returns the security-database-init
// initContainer (see securityDatabaseInitScript), which with replication
// also publishes the security database and prepares replication.log (and,
// in async mode, the journal directories).
func securityDatabaseInitContainer(instance *kubebirdv1.Instance, image string) corev1.Container {
	mounts := []corev1.VolumeMount{{Name: primaryVolumeName, MountPath: primaryDataMountPath}}
	if hasBackupDestination(instance) {
		// Lets securityDatabaseInitScript restore a security database
		// backup left behind by an earlier Instance's backupDatabases
		// under the same name (or restored from S3, see
		// s3BootstrapScript), instead of always falling back to the
		// image's stock default.
		mounts = append(mounts, corev1.VolumeMount{Name: backupVolumeName, MountPath: backupDataMountPath})
	}
	script := securityDatabaseInitScript(instance)
	if !legacyMember(instance, primaryMemberName(instance)) {
		// First: a member promoted to primary takes its databases out of
		// replica mode before anything opens them (see
		// startLegacyPromotion). Never on a legacy instance's "<name>"
		// StatefulSet, whose template an operator upgrade mustn't change.
		script = promoteDatabasesScript() + script
		if instance.Spec.Storage.Shadow != nil {
			// gfix -replica none attaches the database: one whose
			// shadow file isn't there drops its shadow (confirmed
			// against 4.0.3 and 5.0.4).
			mounts = append(mounts, corev1.VolumeMount{Name: shadowVolumeName, MountPath: shadowDataMountPath})
		}
	}
	if replicationEnabled(instance) {
		script += securityDatabasePublishScript(instance) + replicationLogInitScript()
		if asyncReplication(instance) {
			script += asyncReplicationInitScript(instance)
		}
	}
	return corev1.Container{
		Name:            securityDatabaseInitContainerName,
		Image:           image,
		SecurityContext: firebirdSecurityContext(),
		Command:         []string{"sh", "-c", script},
		VolumeMounts:    mounts,
	}
}

// podVolumes returns the Firebird pod's volumes: the primary PVC, the
// aliases ConfigMap, and the backup and shadow volumes when the instance
// has them (see volumeMounts). Replication adds its own.
func podVolumes(instance *kubebirdv1.Instance) []corev1.Volume {
	volumes := []corev1.Volume{
		{
			Name: primaryVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: primaryPVCName(instance)},
			},
		},
		{
			Name: aliasesVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: aliasesConfigMapName(instance)},
				},
			},
		},
	}
	if hasBackupDestination(instance) {
		volumes = append(volumes, backupVolume(instance))
	}
	if instance.Spec.Storage.Shadow != nil {
		volumes = append(volumes, corev1.Volume{
			Name: shadowVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: shadowPVCName(instance)},
			},
		})
	}
	return volumes
}

func volumeMounts(instance *kubebirdv1.Instance) []corev1.VolumeMount {
	mounts := []corev1.VolumeMount{
		{Name: primaryVolumeName, MountPath: primaryDataMountPath},
		{
			Name:      aliasesVolumeName,
			MountPath: aliasesMountPath,
			SubPath:   aliasesMountFileName,
			ReadOnly:  true,
		},
	}
	if hasBackupDestination(instance) {
		mounts = append(mounts, corev1.VolumeMount{Name: backupVolumeName, MountPath: backupDataMountPath})
	}
	if instance.Spec.Storage.Shadow != nil {
		mounts = append(mounts, corev1.VolumeMount{Name: shadowVolumeName, MountPath: shadowDataMountPath})
	}
	return mounts
}
